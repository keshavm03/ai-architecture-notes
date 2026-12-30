# AI Architecture Notes

A static reading library for AI system design, agent harnesses, CS interviews, and networking. The site, downloadable PDFs, and runnable study labs live in `docs/`.

## Read locally

Serve the site from the repository root with `python3 -m http.server 8000 --directory docs`, then open `http://localhost:8000`.

## Study labs

Run `python3 docs/labs/study_labs.py --help` to see the available local labs. The Redis exercise requires the local `redis-server` and `redis-cli` executables.

## Publishing

GitHub Pages serves the `docs/` folder from the `gh-pages` branch. The initial publication uses the same site commit as `docs/architecture-site`. To publish an approved update, advance `gh-pages` to the reviewed site commit.

## Reference reading

- [AI Engineer Interview Questions](https://github.com/ombharatiya/AI-Engineer-Interview-Questions)
- [AI System Design Guide](https://github.com/ombharatiya/ai-system-design-guide)

The website explanations are original. The downloadable study guide cites its sources throughout.
