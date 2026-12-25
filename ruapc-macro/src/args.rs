//! Attribute syntax and wire-name validation, independent of the trait AST.

use syn::{
    Expr, ExprLit, Ident, Lit, LitStr, Meta, Token,
    ext::IdentExt,
    parse::{Parse, ParseStream},
    punctuated::Punctuated,
    spanned::Spanned,
};

#[derive(Default)]
pub(crate) struct ServiceArgs {
    name: Option<LitStr>,
}

impl Parse for ServiceArgs {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let metas = Punctuated::<Meta, Token![,]>::parse_terminated(input)?;
        let mut args = Self::default();

        for meta in metas {
            match meta {
                Meta::NameValue(meta) if meta.path.is_ident("name") => {
                    if args.name.is_some() {
                        return Err(syn::Error::new(
                            meta.path.span(),
                            "duplicate `name` argument",
                        ));
                    }
                    let Expr::Lit(ExprLit {
                        lit: Lit::Str(name),
                        ..
                    }) = meta.value
                    else {
                        return Err(syn::Error::new(
                            meta.value.span(),
                            "`name` must be a string literal",
                        ));
                    };
                    args.name = Some(name);
                }
                Meta::Path(path) if path.is_ident("name") => {
                    return Err(syn::Error::new(
                        path.span(),
                        "`name` requires a string value, for example `name = \"MyService\"`",
                    ));
                }
                Meta::List(meta) if meta.path.is_ident("name") => {
                    return Err(syn::Error::new(meta.span(), "expected `name = \"...\"`"));
                }
                other => {
                    return Err(syn::Error::new(
                        other.span(),
                        "unknown `service` argument; expected `name = \"...\"`",
                    ));
                }
            }
        }
        Ok(args)
    }
}

impl ServiceArgs {
    /// Validate the wire name after applying any override. Keep this in sync
    /// with `Router::add_method` for manually registered services.
    pub(crate) fn resolve_name(self, ident: &Ident) -> syn::Result<LitStr> {
        let name = self
            .name
            .unwrap_or_else(|| LitStr::new(&ident.unraw().to_string(), ident.span()));
        let value = name.value();
        let message = if value.is_empty() {
            "service name cannot be empty"
        } else if matches!(value.as_str(), "." | "..") {
            "service name cannot be `.` or `..`"
        } else if !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
        {
            "service name may contain only ASCII letters, digits, `-`, `.`, `_` and `~`"
        } else {
            return Ok(name);
        };
        Err(syn::Error::new(name.span(), message))
    }
}
