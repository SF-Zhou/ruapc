//! Emit code from validated service declarations.
//!
//! Generated calls use the same statically dispatched contract traits for plain
//! and buffer-carrying responses. Each service registration shares a single
//! handle across its methods. Middleware futures are statically dispatched.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{FnArg, Ident, Signature, parse_quote};

use crate::model::{Method, Service};

pub(crate) fn service(service: Service) -> syn::Result<TokenStream> {
    let krate = crate_path()?;
    let Service {
        attrs,
        conditions,
        visibility,
        ident,
        supertraits,
        name,
        methods,
    } = service;
    let bounds = (!supertraits.is_empty()).then(|| quote!(: #supertraits));
    let declarations = methods.iter().map(trait_method);
    let client_methods: Vec<_> = methods
        .iter()
        .map(|method| client_method(method, &krate))
        .collect();
    let registrations = methods.iter().map(|method| registration(method, &krate));

    // A Send future may require Sync for a shorter reborrow of the client or
    // its buffers. Keep the supertrait bound independent of that lifetime.
    let borrowed = |client: TokenStream| {
        (
            quote!(#client<'_, __RuaPcMiddleware>),
            quote!(for<'__ruapc> #client<'__ruapc, __RuaPcMiddleware>),
        )
    };
    let client_impls = [
        (quote!(#krate::Client<__RuaPcMiddleware>), quote!(Self)),
        borrowed(quote!(#krate::ClientRequest)),
        borrowed(quote!(#krate::ClientWithBuffers)),
    ]
    .into_iter()
    .map(|(client, target)| {
        let bounds = (!supertraits.is_empty()).then(|| quote!(where #target: #supertraits));
        quote! {
            #(#conditions)*
            impl<__RuaPcMiddleware: #krate::Middleware> #ident for #client #bounds {
                #(#client_methods)*
            }
        }
    });

    Ok(quote! {
        #(#attrs)*
        #visibility trait #ident #bounds {
            /// Wire service name used to qualify each RPC method.
            const NAME: &'static str = #name;

            #(#declarations)*

            /// Pass `&mut router` to inherit the router's middleware or
            /// `router.with_middleware(layer)` to add a service-specific layer.
            fn ruapc_export<'__ruapc, __RuaPcMiddleware: #krate::Middleware + 'static>(
                self: ::std::sync::Arc<Self>,
                router: impl ::core::convert::Into<#krate::Routes<'__ruapc, __RuaPcMiddleware>>,
            )
            where
                Self: 'static + ::core::marker::Send + ::core::marker::Sync,
            {
                let (__ruapc_router, __ruapc_service) =
                    #krate::Routes::bind(::core::convert::Into::into(router), self);
                #(#registrations)*
            }
        }

        #(#client_impls)*
    })
}

fn trait_method(method: &Method) -> TokenStream {
    let attrs = &method.attrs;
    let signature = send_signature(method);
    quote!(#(#attrs)* #signature;)
}

/// Declaring the `Send` future in both the trait and client impl lets call sites
/// discharge the bound without examining the generated async body. Using
/// `async fn` for the client impl would make recursive RDMA bootstrap RPCs cause
/// a compiler query cycle while proving that connection setup is `Send`.
fn send_signature(method: &Method) -> Signature {
    let mut signature = method.signature.clone();
    let response = &method.response;
    signature.asyncness = None;
    signature.output = parse_quote! {
        -> impl ::core::future::Future<Output = #response> + ::core::marker::Send
    };
    signature
}

fn client_method(method: &Method, krate: &TokenStream) -> TokenStream {
    let attrs = &method.attrs;
    let response = &method.response;
    let wire_name = &method.wire_name;
    let mut signature = send_signature(method);
    // Keep each argument's type (including aliases), while giving generated
    // bodies stable bindings regardless of the user's argument patterns.
    for (argument, name) in signature.inputs.iter_mut().skip(1).zip(["ctx", "req"]) {
        if let FnArg::Typed(argument) = argument {
            let ident = Ident::new(name, proc_macro2::Span::mixed_site());
            argument.pat = parse_quote!(#ident);
        }
    }
    let ctx = Ident::new("ctx", proc_macro2::Span::mixed_site());
    let req = Ident::new("req", proc_macro2::Span::mixed_site());
    quote! {
        #(#attrs)*
        #signature {
            <#response as #krate::ResponseContract>::call(
                self, #ctx, #req, #krate::__method_name!(#wire_name),
            )
        }
    }
}

fn registration(method: &Method, krate: &TokenStream) -> TokenStream {
    let conditions = &method.conditions;
    let ident = &method.signature.ident;
    let request = &method.request;
    let response = &method.response;
    let wire_name = &method.wire_name;
    let name = quote!(#krate::__method_name!(#wire_name));
    quote! {
        #(#conditions)*
        {
            let service = ::std::sync::Arc::clone(&__ruapc_service);
            let dispatch = move |ctx, payload| {
                #krate::spawn_handler_with_status(ctx, #wire_name, payload, |mut ctx, payload| {
                    let service = ::std::sync::Arc::clone(&service);
                    async move {
                        if let Some(status) = ctx.expired_dispatch_status() {
                            return status;
                        }
                        let (this, middleware) = &*service;
                        let outcome = ctx.invoke_for_dispatch(
                            middleware, payload, &**this, Self::#ident,
                        ).await;
                        match outcome {
                            Ok(result) => ctx.send_rsp_for_dispatch(result).await,
                            Err(err) => {
                                if let Some(status) = ctx.expired_dispatch_status() {
                                    return status;
                                }
                                ctx.send_err_rsp_for_dispatch(err).await
                            }
                        }
                    }
                });
                Ok(())
            };
            __ruapc_router.add_service_method::<#request, #response>(
                #name, ::std::boxed::Box::new(dispatch),
            );
        }
    }
}

/// Resolve a renamed dependency as well as invocations inside RuaPC itself.
/// Missing dependencies are a macro diagnostic, not a misleading `crate::...`
/// lookup in the caller's unrelated crate.
///
/// `Itself` also spells the crate as `::ruapc` instead of `crate`: doctests
/// compile the snippet as a separate crate, where `crate::...` names the
/// doctest harness. In-crate expansion resolves `::ruapc` through the crate
/// root's `extern crate self as ruapc;`; doctest snippets resolve it through
/// the `--extern ruapc` that rustdoc passes.
fn crate_path() -> syn::Result<TokenStream> {
    match proc_macro_crate::crate_name("ruapc") {
        Ok(proc_macro_crate::FoundCrate::Name(name)) => {
            let ident = Ident::new(&name, proc_macro2::Span::call_site());
            Ok(quote!(::#ident))
        }
        Ok(proc_macro_crate::FoundCrate::Itself) => Ok(quote!(::ruapc)),
        Err(error) => Err(syn::Error::new(proc_macro2::Span::call_site(), error)),
    }
}
