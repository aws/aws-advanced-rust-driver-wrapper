// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Binds a context's parameter substitutions onto the application's params.
//!
//! Replacement bytes are owned, but tokio-postgres takes a slice of borrowed
//! `ToSql` values, so binding is two steps: build [`BoundParams`] (owning the
//! replacements), then borrow them with [`BoundParams::as_refs`] for the call.
//! The application's own values are never mutated, so a re-issued call starts
//! from the original values.

use aws_advanced_rust_driver_wrapper_core::{
    ConnectionStringParser, DriverDialect, PipelineContext,
};
use tokio_postgres::types::ToSql;

/// One bound parameter slot.
enum BoundParam<'p> {
    /// The application's original value, untouched.
    Borrowed(&'p (dyn ToSql + Sync)),
    /// Wrapper-owned replacement bytes, bound as `bytea`.
    OwnedBytea(Vec<u8>),
}

/// Parameter slots for one call; owns replacement values so the references
/// handed to the driver stay valid.
pub(crate) struct BoundParams<'p> {
    slots: Vec<BoundParam<'p>>,
}

impl BoundParams<'_> {
    /// The parameters as the driver expects them, in `$N` order.
    pub(crate) fn as_refs(&self) -> Vec<&(dyn ToSql + Sync)> {
        self.slots
            .iter()
            .map(|slot| match slot {
                BoundParam::Borrowed(p) => *p,
                BoundParam::OwnedBytea(bytes) => bytes as &(dyn ToSql + Sync),
            })
            .collect()
    }
}

/// Bind `params`, replacing each position that has a substitution on `ctx`
/// (keyed by 1-based `$N` ordinal) with its bytes and borrowing every other
/// parameter unchanged. Substitutions for ordinals past the end of `params`
/// are ignored.
pub(crate) fn bind_params<'p, D, P>(
    ctx: &PipelineContext<'_, D, P>,
    params: &[&'p (dyn ToSql + Sync)],
) -> BoundParams<'p>
where
    D: DriverDialect,
    P: ConnectionStringParser,
{
    // Borrow the plan rather than cloning it; only the bytes actually bound to a
    // position are copied (they must be owned to outlive the lock).
    ctx.with_parameter_substitution(|plan| {
        let slots = (1u32..)
            .zip(params)
            .map(
                |(ordinal, p)| match plan.and_then(|plan| plan.by_ordinal.get(&ordinal)) {
                    Some(bytes) => BoundParam::OwnedBytea(bytes.clone()),
                    None => BoundParam::Borrowed(*p),
                },
            )
            .collect();
        BoundParams { slots }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{ContextFixture, encode};
    use aws_advanced_rust_driver_wrapper_core::ParameterSubstitution;
    use rstest::rstest;
    use std::collections::HashMap;
    use tokio_postgres::types::Type;

    /// Asserts slot `i` is the very reference the application passed.
    fn assert_borrowed(refs: &[&(dyn ToSql + Sync)], params: &[&(dyn ToSql + Sync)], i: usize) {
        assert!(
            std::ptr::addr_eq(refs[i], params[i]),
            "slot {} should borrow the original parameter",
            i + 1
        );
    }

    #[rstest]
    #[case::no_plan(None)]
    #[case::empty_plan(Some(HashMap::new()))]
    #[case::only_out_of_range(Some(HashMap::from([(4, vec![1]), (99, vec![2])])))]
    fn unsubstituted_params_are_borrowed(#[case] plan: Option<HashMap<u32, Vec<u8>>>) {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        if let Some(by_ordinal) = plan {
            ctx.set_parameter_substitution(ParameterSubstitution { by_ordinal });
        }
        let (a, b, c) = (7i32, "text".to_string(), vec![1u8, 2]);
        let params: [&(dyn ToSql + Sync); 3] = [&a, &b, &c];

        let bound = bind_params(&ctx, &params);
        let refs = bound.as_refs();

        assert_eq!(refs.len(), params.len());
        for i in 0..params.len() {
            assert_borrowed(&refs, &params, i);
        }
        assert_eq!(encode(refs[0], &Type::INT4), 7i32.to_be_bytes());
        assert_eq!(encode(refs[1], &Type::TEXT), b"text");
        assert_eq!(encode(refs[2], &Type::BYTEA), [1, 2]);
    }

    #[rstest]
    #[case::first(1, vec![0xDE, 0xAD])]
    #[case::middle(2, vec![0xBE, 0xEF, 0x00])]
    #[case::last(3, vec![])]
    fn substituted_ordinal_binds_owned_bytea(#[case] ordinal: u32, #[case] bytes: Vec<u8>) {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        ctx.set_parameter_substitution(ParameterSubstitution {
            by_ordinal: HashMap::from([(ordinal, bytes.clone()), (10, vec![0xFF])]),
        });
        let (a, b, c) = ("one".to_string(), "two".to_string(), "three".to_string());
        let params: [&(dyn ToSql + Sync); 3] = [&a, &b, &c];

        let bound = bind_params(&ctx, &params);
        let refs = bound.as_refs();

        assert_eq!(refs.len(), params.len());
        let substituted = (ordinal - 1) as usize;
        assert_eq!(encode(refs[substituted], &Type::BYTEA), bytes);
        assert!(!std::ptr::addr_eq(refs[substituted], params[substituted]));
        for i in (0..params.len()).filter(|&i| i != substituted) {
            assert_borrowed(&refs, &params, i);
        }
        // The application's values are left as they were.
        assert_eq!(
            (a.as_str(), b.as_str(), c.as_str()),
            ("one", "two", "three")
        );
    }

    #[test]
    fn binding_leaves_plan_on_context() {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        let plan = ParameterSubstitution {
            by_ordinal: HashMap::from([(1, vec![9])]),
        };
        ctx.set_parameter_substitution(plan.clone());
        let a = 1i64;
        let params: [&(dyn ToSql + Sync); 1] = [&a];

        let first = encode(bind_params(&ctx, &params).as_refs()[0], &Type::BYTEA);
        let second = encode(bind_params(&ctx, &params).as_refs()[0], &Type::BYTEA);

        assert_eq!(first, [9]);
        assert_eq!(second, [9]);
        assert_eq!(ctx.parameter_substitution(), Some(plan));
    }

    #[test]
    fn empty_params_bind_to_empty() {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        ctx.set_parameter_substitution(ParameterSubstitution {
            by_ordinal: HashMap::from([(1, vec![1])]),
        });
        assert!(bind_params(&ctx, &[]).as_refs().is_empty());
    }
}
