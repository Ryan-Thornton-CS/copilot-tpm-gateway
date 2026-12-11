# Gateway development

- Run the complete suite with `python -m pytest` after installing the `dev` extra. The exact 502 acceptance test takes at least 15 seconds.
- Run `python -m ruff check app tests` and `python -m ruff format --check app tests`.
- Preserve application payload bytes and the fixed upstream authority. Inspect only bounded metadata, never rewrite inference payloads, and never automatically replay after downstream response headers have started.
- Keep the supported launcher single-worker unless quota state is made shared across processes.
