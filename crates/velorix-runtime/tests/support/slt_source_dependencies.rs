use datafusion::sql::sqlparser::ast::{
    ObjectName, Query, Select, SelectFlavor, TableFactor, Visit, Visitor,
};
use std::ops::ControlFlow;

/// Collect physical source names in AST/SQL order, resolving CTE names by lexical scope.
pub(super) fn source_dependencies(query: &Query) -> Result<Vec<String>, &'static str> {
    let deps = source_dependencies_with_local_factors(query, |_| false)?;
    debug_assert!(!deps.has_local_factors);
    Ok(deps.names)
}

pub(super) struct SourceDependencies {
    pub(super) names: Vec<String>,
    pub(super) has_local_factors: bool,
}

/// The EXPLAIN harness can recognize a local operator, never a catalog grant.
/// All ordinary reads and setup statements use the strict entry point above.
pub(super) fn source_dependencies_with_local_factors(
    query: &Query,
    local_factor: fn(&TableFactor) -> bool,
) -> Result<SourceDependencies, &'static str> {
    struct Sources {
        names: Vec<String>,
        scopes: Vec<QueryScope>,
        root_body_has_source: bool,
        local_factor: fn(&TableFactor) -> bool,
        has_local_factors: bool,
        local_call_name: Option<*const ObjectName>,
    }

    #[derive(Default)]
    struct QueryScope {
        query_addr: usize,
        body_names: Vec<String>,
        cte_body_names: Vec<(usize, Vec<String>)>,
        in_root_body: bool,
    }

    impl Visitor for Sources {
        type Break = &'static str;

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
            if query.with.as_ref().is_some_and(|with| {
                with.cte_tables
                    .iter()
                    .any(|cte| cte.alias.name.quote_style.is_some())
            }) {
                return ControlFlow::Break("adapter_preparation_quoted_cte_unsupported");
            }
            if query.with.as_ref().is_some_and(|with| {
                with.cte_tables.iter().any(|cte| {
                    cte.alias.name.value.is_empty()
                        || !cte
                            .alias
                            .name
                            .value
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                })
            }) {
                return ControlFlow::Break("adapter_preparation_simple_cte_name_required");
            }
            let address = query as *const Query as usize;
            let (inherited, in_root_body) = self.scopes.last().map_or_else(
                || (Vec::new(), true),
                |parent| {
                    parent
                        .cte_body_names
                        .iter()
                        .find(|(child, _)| *child == address)
                        .map(|(_, names)| (names.clone(), false))
                        .unwrap_or_else(|| (parent.body_names.clone(), parent.in_root_body))
                },
            );
            let mut body_names = inherited.clone();
            let cte_body_names = query
                .with
                .as_ref()
                .map(|with| {
                    body_names.extend(
                        with.cte_tables
                            .iter()
                            .map(|cte| cte.alias.name.value.clone()),
                    );
                    with.cte_tables
                        .iter()
                        .enumerate()
                        .map(|(index, cte)| {
                            let visible = if with.recursive {
                                with.cte_tables.len()
                            } else {
                                index
                            };
                            let mut names = inherited.clone();
                            names.extend(
                                with.cte_tables[..visible]
                                    .iter()
                                    .map(|previous| previous.alias.name.value.clone()),
                            );
                            (cte.query.as_ref() as *const Query as usize, names)
                        })
                        .collect()
                })
                .unwrap_or_default();
            self.scopes.push(QueryScope {
                query_addr: address,
                body_names,
                cte_body_names,
                in_root_body,
            });
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
            let scope = self.scopes.pop().expect("query visitor scope is balanced");
            debug_assert_eq!(scope.query_addr, query as *const Query as usize);
            ControlFlow::Continue(())
        }

        fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
            if matches!(select.flavor, SelectFlavor::Standard) {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break("adapter_preparation_select_order_unsupported")
            }
        }

        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
            match factor {
                TableFactor::Table { args: None, .. } | TableFactor::Derived { .. } => {
                    ControlFlow::Continue(())
                }
                TableFactor::Table {
                    name,
                    args: Some(_),
                    ..
                } if (self.local_factor)(factor) => {
                    // sqlparser visits the function's ObjectName as a relation.
                    // Skip just this node, not a table of the same name elsewhere.
                    self.has_local_factors = true;
                    self.local_call_name = Some(std::ptr::from_ref(name));
                    ControlFlow::Continue(())
                }
                TableFactor::UNNEST { .. } if (self.local_factor)(factor) => {
                    self.has_local_factors = true;
                    ControlFlow::Continue(())
                }
                _ => ControlFlow::Break("adapter_preparation_plain_table_required"),
            }
        }

        fn pre_visit_relation(&mut self, name: &ObjectName) -> ControlFlow<Self::Break> {
            if self.local_call_name == Some(std::ptr::from_ref(name)) {
                self.local_call_name = None;
                return ControlFlow::Continue(());
            }
            if name.0.len() != 1 {
                return ControlFlow::Break("qualified_relation_unsupported");
            }
            let Some(ident) = name.0[0].as_ident() else {
                return ControlFlow::Break("qualified_relation_unsupported");
            };
            if ident.quote_style.is_some() {
                return ControlFlow::Break("adapter_preparation_unquoted_relation_required");
            }
            let relation = &ident.value;
            if relation.is_empty()
                || !relation
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                return ControlFlow::Break("qualified_relation_unsupported");
            }
            if self.scopes.last().is_some_and(|scope| scope.in_root_body) {
                self.root_body_has_source = true;
            }
            if self.scopes.last().is_some_and(|scope| {
                scope
                    .body_names
                    .iter()
                    .any(|cte| cte.eq_ignore_ascii_case(relation))
            }) {
                return ControlFlow::Continue(());
            }
            if !self
                .names
                .iter()
                .any(|old| old.eq_ignore_ascii_case(relation))
            {
                self.names.push(relation.clone());
            }
            ControlFlow::Continue(())
        }
    }

    let mut sources = Sources {
        names: Vec::new(),
        scopes: Vec::new(),
        root_body_has_source: false,
        local_factor,
        has_local_factors: false,
        local_call_name: None,
    };
    match query.visit(&mut sources) {
        ControlFlow::Break(reason) => Err(reason),
        ControlFlow::Continue(()) if !sources.names.is_empty() && !sources.root_body_has_source => {
            Err("adapter_preparation_requires_from")
        }
        ControlFlow::Continue(()) => Ok(SourceDependencies {
            names: sources.names,
            has_local_factors: sources.has_local_factors,
        }),
    }
}
