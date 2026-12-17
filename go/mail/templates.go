package mail

import (
	"bytes"
	"fmt"
	"html"
	htmltpl "html/template"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	texttpl "text/template"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

var (
	blockTagRE = regexp.MustCompile(`(?i)<(br|p|div|li|tr)[^>]*>`)
	anyTagRE   = regexp.MustCompile(`<[^>]+>`)
	spaceRE    = regexp.MustCompile(`[ \t]+\n|\n{3,}`)
)

// RenderedEmail contains the rendered subject, plain-text body, and optional HTML body.
type RenderedEmail struct {
	Subject  string
	TextBody string
	HTMLBody *string
}

// HTMLToPlainText produces a readable plain-text fallback from HTML markup.
func HTMLToPlainText(markup string) string {
	withBreaks := blockTagRE.ReplaceAllString(markup, "\n")
	stripped := anyTagRE.ReplaceAllString(withBreaks, "")
	cleaned := html.UnescapeString(stripped)
	cleaned = spaceRE.ReplaceAllString(cleaned, "\n\n")
	return strings.TrimSpace(cleaned)
}

// TemplateRenderer renders email subject, HTML (autoescaped), and plain-text templates with strict key checks.
type TemplateRenderer struct {
	templateDir string
	templates   map[string]string
}

// NewTemplateRenderer constructs a TemplateRenderer from either a directory or an in-memory template map.
func NewTemplateRenderer(templateDir string, templates map[string]string) (*TemplateRenderer, error) {
	if templateDir == "" && templates == nil {
		return nil, core.ConfigurationError("Provide either template_dir or templates mapping", nil)
	}
	var copied map[string]string
	if templates != nil {
		copied = make(map[string]string, len(templates))
		for k, v := range templates {
			copied[k] = v
		}
	}
	return &TemplateRenderer{
		templateDir: templateDir,
		templates:   copied,
	}, nil
}

func (r *TemplateRenderer) loadTemplate(name string) (string, bool, error) {
	if r.templates != nil {
		src, ok := r.templates[name]
		return src, ok, nil
	}
	path := filepath.Join(r.templateDir, name)
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, core.ConfigurationError(fmt.Sprintf("Failed to read template %q: %v", name, err), nil)
	}
	return string(raw), true, nil
}

func renderTextTemplate(name, src string, ctx map[string]any) (string, error) {
	t, err := texttpl.New(name).Option("missingkey=error").Parse(src)
	if err != nil {
		return "", core.ConfigurationError(fmt.Sprintf("Template syntax error in %q: %v", name, err), nil)
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, ctx); err != nil {
		return "", core.ConfigurationError(fmt.Sprintf("Template render error in %q: %v", name, err), nil)
	}
	return buf.String(), nil
}

func renderHTMLTemplate(name, src string, ctx map[string]any) (string, error) {
	t, err := htmltpl.New(name).Option("missingkey=error").Parse(src)
	if err != nil {
		return "", core.ConfigurationError(fmt.Sprintf("Template syntax error in %q: %v", name, err), nil)
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, ctx); err != nil {
		return "", core.ConfigurationError(fmt.Sprintf("Template render error in %q: %v", name, err), nil)
	}
	return buf.String(), nil
}

// Render renders <templateName>.subject.(j2|tpl), .html.(j2|tpl), and .txt.(j2|tpl).
func (r *TemplateRenderer) Render(templateName string, ctx map[string]any) (RenderedEmail, error) {
	if ctx == nil {
		ctx = map[string]any{}
	}
	find := func(suffixes ...string) (string, string, bool, error) {
		for _, s := range suffixes {
			name := templateName + s
			src, ok, err := r.loadTemplate(name)
			if err != nil {
				return "", "", false, err
			}
			if ok {
				return name, src, true, nil
			}
		}
		return "", "", false, nil
	}

	subjName, subjSrc, hasSubj, err := find(".subject.j2", ".subject.tpl", ".subject")
	if err != nil {
		return RenderedEmail{}, err
	}
	if !hasSubj {
		return RenderedEmail{}, core.ConfigurationError(fmt.Sprintf("Missing subject template %q", templateName+".subject.j2"), nil)
	}
	subject, err := renderTextTemplate(subjName, subjSrc, ctx)
	if err != nil {
		return RenderedEmail{}, err
	}
	subject = strings.TrimSpace(subject)

	htmlName, htmlSrc, hasHTML, err := find(".html.j2", ".html.tpl", ".html")
	if err != nil {
		return RenderedEmail{}, err
	}
	txtName, txtSrc, hasTxt, err := find(".txt.j2", ".txt.tpl", ".txt")
	if err != nil {
		return RenderedEmail{}, err
	}
	if !hasHTML && !hasTxt {
		return RenderedEmail{}, core.ConfigurationError(fmt.Sprintf("Missing both HTML and text templates for %q", templateName), nil)
	}

	var htmlBody *string
	if hasHTML {
		rendered, err := renderHTMLTemplate(htmlName, htmlSrc, ctx)
		if err != nil {
			return RenderedEmail{}, err
		}
		htmlBody = &rendered
	}

	var textBody string
	if hasTxt {
		rendered, err := renderTextTemplate(txtName, txtSrc, ctx)
		if err != nil {
			return RenderedEmail{}, err
		}
		textBody = rendered
	} else if htmlBody != nil {
		textBody = HTMLToPlainText(*htmlBody)
	}

	return RenderedEmail{
		Subject:  subject,
		TextBody: textBody,
		HTMLBody: htmlBody,
	}, nil
}
