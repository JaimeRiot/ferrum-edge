use std::collections::HashMap;

use ferrum_core::{FerrumManifest, HttpMethod, RouteSpec};
use ferrum_query::CompiledValidation;
use http::Method;

#[derive(Debug, Clone)]
pub struct RouteMatch<'a> {
    pub route: &'a RouteSpec,
    pub validation: Option<&'a CompiledValidation>,
    pub params: HashMap<String, String>,
}

#[derive(Debug, Clone)]
struct CompiledEntry {
    spec: RouteSpec,
    validation: Option<CompiledValidation>,
    segments: Vec<Segment>,
}

#[derive(Debug, Clone)]
enum Segment {
    Literal(String),
    Param(String),
}

/// Deterministic Express/NestJS-style route matcher.
#[derive(Debug, Clone, Default)]
pub struct CompiledRouter {
    entries: Vec<CompiledEntry>,
}

impl CompiledRouter {
    pub fn from_manifest(manifest: &FerrumManifest) -> Self {
        let mut entries: Vec<CompiledEntry> = manifest
            .routes
            .iter()
            .map(|r| {
                let segments = split_path(&r.path_pattern)
                    .into_iter()
                    .map(|seg| {
                        if let Some(name) = seg.strip_prefix(':') {
                            Segment::Param(name.to_string())
                        } else {
                            Segment::Literal(seg)
                        }
                    })
                    .collect();
                let validation = r.validation_ir.clone().map(CompiledValidation::compile);
                CompiledEntry {
                    spec: r.clone(),
                    validation,
                    segments,
                }
            })
            .collect();

        // Sort so literal-heavy routes always take precedence over param routes
        entries.sort_by(|a, b| {
            let a_literals = a
                .segments
                .iter()
                .filter(|s| matches!(s, Segment::Literal(_)))
                .count();
            let b_literals = b
                .segments
                .iter()
                .filter(|s| matches!(s, Segment::Literal(_)))
                .count();
            b_literals
                .cmp(&a_literals)
                .then_with(|| b.segments.len().cmp(&a.segments.len()))
        });

        Self { entries }
    }

    pub fn match_route(&self, method: &Method, path: &str) -> Option<RouteMatch<'_>> {
        let target_method = to_http_method(method)?;
        let path_segs = split_path(path);

        for entry in &self.entries {
            if entry.spec.method != target_method {
                continue;
            }
            if entry.segments.len() != path_segs.len() {
                continue;
            }
            let mut params = HashMap::new();
            let mut matched = true;
            for (pat_seg, actual_seg) in entry.segments.iter().zip(path_segs.iter()) {
                match pat_seg {
                    Segment::Literal(lit) => {
                        if lit != actual_seg {
                            matched = false;
                            break;
                        }
                    }
                    Segment::Param(name) => {
                        params.insert(name.clone(), actual_seg.clone());
                    }
                }
            }
            if matched {
                return Some(RouteMatch {
                    route: &entry.spec,
                    validation: entry.validation.as_ref(),
                    params,
                });
            }
        }
        None
    }
}

fn split_path(path: &str) -> Vec<String> {
    path.trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn to_http_method(m: &Method) -> Option<HttpMethod> {
    match *m {
        Method::GET => Some(HttpMethod::Get),
        Method::HEAD => Some(HttpMethod::Head),
        Method::POST => Some(HttpMethod::Post),
        Method::PUT => Some(HttpMethod::Put),
        Method::PATCH => Some(HttpMethod::Patch),
        Method::DELETE => Some(HttpMethod::Delete),
        Method::OPTIONS => Some(HttpMethod::Options),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrum_core::{RolloutPolicy, RouteAuthSpec, RouteMode};

    fn dummy_route(id: &str, path: &str) -> RouteSpec {
        RouteSpec {
            id: id.into(),
            method: HttpMethod::Get,
            path_pattern: path.into(),
            mode: RouteMode::EdgeCachedProxy,
            auth: RouteAuthSpec::default(),
            cache_policy: None,
            invalidate_tables: vec![],
            validation_ir: None,
            query_ir: None,
            rollout: RolloutPolicy::default(),
            reason: None,
        }
    }

    #[test]
    fn literal_route_beats_param_route_and_extracts_params() {
        let manifest = FerrumManifest::new(vec![
            dummy_route("by_id", "/api/orders/:id"),
            dummy_route("summary", "/api/orders/summary"),
        ]);
        let router = CompiledRouter::from_manifest(&manifest);

        let m1 = router
            .match_route(&Method::GET, "/api/orders/summary")
            .unwrap();
        assert_eq!(m1.route.id, "summary");

        let m2 = router
            .match_route(&Method::GET, "/api/orders/ord-99")
            .unwrap();
        assert_eq!(m2.route.id, "by_id");
        assert_eq!(m2.params.get("id").map(String::as_str), Some("ord-99"));
    }
}
