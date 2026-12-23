//! The attribute `#[retry_deadlocks]` of `asaroton-store`.
//!
//! `InnoDB` ends a deadlock by rolling one of the transactions back, and expects the application to
//! run it again. On an implementation of a store trait for `MySqlStore` the attribute does so for
//! every `async` method that returns a `Result`. It leaves an implementation for another store as it
//! is, so that the macros which write one for each store can carry it.
//!
//! The whole method runs again. That is right as long as all it writes is in one transaction, which
//! the deadlock has undone, or as writing it twice does no harm.

use proc_macro::TokenStream;
use quote::quote;
use syn::{
    FnArg, Ident, ImplItem, ImplItemFn, ItemImpl, Pat, ReturnType, Type, parse_macro_input,
    parse_quote,
};

/// Put it above `#[async_trait]`, which must see the methods after this attribute.
#[proc_macro_attribute]
pub fn retry_deadlocks(_: TokenStream, item: TokenStream) -> TokenStream {
    let mut item = parse_macro_input!(item as ItemImpl);
    if is_named(&item.self_ty, "MySqlStore") {
        for member in &mut item.items {
            if let ImplItem::Fn(method) = member {
                retry(method);
            }
        }
    }
    quote!(#item).into()
}

fn is_named(ty: &Type, name: &str) -> bool {
    match ty {
        // A type that a macro_rules! macro passes on is in an invisible group.
        Type::Group(group) => is_named(&group.elem, name),
        Type::Path(path) => (path.path.segments.last()).is_some_and(|last| last.ident == name),
        _ => false,
    }
}

fn retry(method: &mut ImplItemFn) {
    let returns_result = match &method.sig.output {
        ReturnType::Type(_, ty) => is_named(ty, "Result"),
        ReturnType::Default => false,
    };
    if method.sig.asyncness.is_none() || !returns_result {
        return;
    }
    // Each run gets a copy of what the method owns. References are copied anyway.
    let mut owned: Vec<Ident> = Vec::new();
    for argument in &mut method.sig.inputs {
        if let FnArg::Typed(argument) = argument
            && !matches!(*argument.ty, Type::Reference(_))
            && let Pat::Ident(pattern) = &mut *argument.pat
        {
            owned.push(pattern.ident.clone());
        }
    }
    let body = &method.block;
    method.block = parse_quote!({
        let mut deadlocks = crate::deadlock::Deadlocks::default();
        loop {
            let result = {
                #(let #owned = ::core::clone::Clone::clone(&#owned);)*
                async move #body.await
            };
            let Some(wait) = deadlocks.wait(&result) else {
                return result;
            };
            ::core::mem::drop(result);
            crate::deadlock::sleep(wait).await;
        }
    });
}
