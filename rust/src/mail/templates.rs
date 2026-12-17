use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::LazyLock;

use minijinja::{AutoEscape, Environment, UndefinedBehavior, path_loader};
use regex::Regex;
use serde_json::Value;

use crate::core::errors::{ArgusError, ArgusResult};

static BREAK_TAG_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<(br|p|div|li|tr)[^>]*>").expect("valid regex"));
static TAG_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<[^>]+>").expect("valid regex"));
static SPACE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[ \t]+\n|\n{3,}").expect("valid regex"));

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedEmail {
    pub subject: String,
    pub text_body: String,
    pub html_body: Option<String>,
}

fn unescape_html_basic(input: &str) -> String {
    input
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&#x27;", "'")
        .replace("&nbsp;", " ")
}

/// Converts HTML into a readable plain-text fallback.
#[must_use]
pub fn html_to_plain_text(html: &str) -> String {
    let with_breaks = BREAK_TAG_RE.replace_all(html, "\n");
    let stripped = TAG_RE.replace_all(&with_breaks, "");
    let unescaped = unescape_html_basic(&stripped);
    let cleaned = SPACE_RE.replace_all(&unescaped, "\n\n");
    cleaned.trim().to_owned()
}

fn should_autoescape(name: &str) -> AutoEscape {
    if name.ends_with(".html")
        || name.ends_with(".html.j2")
        || name.ends_with(".xml")
        || name.ends_with(".xml.j2")
    {
        AutoEscape::Html
    } else {
        AutoEscape::None
    }
}

/// Jinja2-compatible email template renderer using `minijinja` with strict undefined checking
/// and HTML autoescaping.
pub struct TemplateRenderer {
    env: Environment<'static>,
}

impl TemplateRenderer {
    /// Creates a renderer loading templates from a directory or an in-memory map.
    pub fn new(
        template_dir: Option<PathBuf>,
        templates: Option<HashMap<String, String>>,
    ) -> ArgusResult<Self> {
        let mut env = Environment::new();
        env.set_undefined_behavior(UndefinedBehavior::Strict);
        env.set_auto_escape_callback(should_autoescape);

        if let Some(dir) = template_dir {
            env.set_loader(path_loader(dir));
        } else if let Some(map) = templates {
            for (name, src) in map {
                env.add_template_owned(name, src).map_err(|e| {
                    ArgusError::configuration(format!("Invalid template syntax: {e}"))
                })?;
            }
        } else {
            return Err(ArgusError::configuration(
                "Provide either template_dir or templates mapping",
            ));
        }

        Ok(Self { env })
    }

    pub fn render(&self, template_name: &str, context: &Value) -> ArgusResult<RenderedEmail> {
        let subject_tpl = format!("{template_name}.subject.j2");
        let html_tpl = format!("{template_name}.html.j2");
        let txt_tpl = format!("{template_name}.txt.j2");

        let mj_ctx = minijinja::Value::from(minijinja::value::Serde(context));
        let subj_tmpl = self.env.get_template(&subject_tpl).map_err(|e| {
            if e.kind() == minijinja::ErrorKind::TemplateNotFound {
                ArgusError::configuration(format!("Missing subject template {subject_tpl:?}"))
            } else {
                ArgusError::configuration(format!("Subject template error: {e}"))
            }
        })?;
        let subject = subj_tmpl
            .render(mj_ctx.clone())
            .map_err(|e| ArgusError::configuration(format!("Template render error: {e}")))?
            .trim()
            .to_owned();

        let html_tmpl = match self.env.get_template(&html_tpl) {
            Ok(t) => Some(t),
            Err(e) if e.kind() == minijinja::ErrorKind::TemplateNotFound => None,
            Err(e) => {
                return Err(ArgusError::configuration(format!(
                    "HTML template error: {e}"
                )));
            }
        };
        let txt_tmpl = match self.env.get_template(&txt_tpl) {
            Ok(t) => Some(t),
            Err(e) if e.kind() == minijinja::ErrorKind::TemplateNotFound => None,
            Err(e) => {
                return Err(ArgusError::configuration(format!(
                    "Text template error: {e}"
                )));
            }
        };

        if html_tmpl.is_none() && txt_tmpl.is_none() {
            return Err(ArgusError::configuration(format!(
                "Missing both {html_tpl:?} and {txt_tpl:?}"
            )));
        }

        let html_body =
            match html_tmpl {
                Some(t) => Some(t.render(mj_ctx.clone()).map_err(|e| {
                    ArgusError::configuration(format!("Template render error: {e}"))
                })?),
                None => None,
            };

        let text_body = match txt_tmpl {
            Some(t) => t
                .render(mj_ctx)
                .map_err(|e| ArgusError::configuration(format!("Template render error: {e}")))?,
            None => html_to_plain_text(html_body.as_deref().expect("checked")),
        };

        Ok(RenderedEmail {
            subject,
            text_body,
            html_body,
        })
    }
}
