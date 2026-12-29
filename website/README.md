# The website

The source of <https://jospablo777.github.io/mage-ml/>: a page that explains MageML, and the
documentation of `docs/` as a site with search. Everything is plain HTML, CSS and JavaScript
that `build.py` writes; there is no framework, and the pages can be read without JavaScript.

## Build it

```bash
npm ci --prefix website                                                  # fonts, search, diagrams
uv run --only-group website python website/build.py --serve              # http://127.0.0.1:4321/mage-ml/
uv run --only-group website python -m unittest discover -s website       # the tests
```

`build.py` writes to `website/dist` in a few seconds and fails on a link or an anchor that leads
nowhere. Run it again after a change; the server keeps serving the folder. `--no-search` leaves
the search index out.

## Where things are

| | |
| --- | --- |
| `templates/landing.html` | The landing page. Its text is here, and what repeats is in `data/`. |
| `data/messages.yaml`, `rest.yaml`, `files.yaml`, `connections.yaml` | The messages, the other features, the files it explains, and names for the systems the docs have pages for. |
| `data/measurements.yaml` | The numbers of the charts and the speeds the text gives, with the page of the docs that explains each one. |
| `data/projects.yaml` | The projects made with MageML, with the words of their tutorials behind each number. |
| `data/example.json`, `images/churn_report.webp` | [The recorded run](#the-recorded-run). |
| `docs.py` | A page of `docs/` as HTML. It extends the converter of `docs-md/` (`scripts/docs/export_markdown.py`). |
| `social.py` | The picture that a chat shows for a link. |
| `assets/css`, `assets/js` | One file for every page, one for the landing page and one for the docs. |
| `example/shop` | The project that the page shows. [Run it yourself](example/README.md). |

The crab, the icons of the blocks, their colors and the version come from the app and the
package: change them there. The crab and the icons are read when the site is built.

## Rules

- **A number has a source.** A speed goes in `measurements.yaml` with the page of the docs that
  says how it was measured, what the text says of the example comes from the recorded run, and
  a project's numbers are in its tutorial. The tests compare all of them.
- **A page asks nothing of another site.** No fonts, scripts or counters from elsewhere, because
  the page says so. An image that a page of `docs/` takes from another site is left out here,
  unless GitHub serves it.
- **Pictures are ours.** They are captures of MageML, charts drawn from numbers, and the app's
  pixel crab. Nothing comes from an image generator.
- **It works for everyone.** Light and dark, a phone and a wide screen, a keyboard, no
  JavaScript, and nothing that moves for who asked their system for less motion.
- **It says what MageML does today.** A feature that is not released is not on the page.

## The recorded run

The editor at the top of the page plays back a real run of `example/shop`: `data/example.json`
has each block's time, tests, log, first rows and a chart of every column over all the rows. To
record it again after changing the example or for a new version of MageML,
[make a copy of the project](example/README.md#run-it) and, from the root of this repository with
the environment of that copy active:

```bash
uv pip install pillow
python website/example/record.py <copy>/shop
# With `mage service run churn -p <copy>/shop --port 6790` in another terminal:
python website/example/record.py <copy>/shop --service http://127.0.0.1:6790
```

A test fails while the files of `example/shop` are not the ones that were recorded. The pictures
of ColumnAtlas (`images/atlas.*.webp`) are captures of the output of `load_orders` in the app, in
each theme, at 1190 by 694 points and twice that in pixels.

## Deploy it

`.github/workflows/website.yml` tests, builds and deploys the site when a change to `website/` or
`docs/` reaches `main`, and builds it without deploying on a pull request. GitHub Pages serves one
site, and the package index of the releases is in it too, so that workflow puts both up together:
see [Releasing MageML](../docs/development/releasing.md#the-index-and-the-website). The deployment
passes only when the live site answers with the build it sent (`deployment.txt`).

What GitHub Pages asks for, which the build checks: everything under `/mage-ml/`, a name written
with the same capitals in the link and in the file, no links between files, no names that start
with a dot, and less than 1 GB.

## Licenses

The fonts are Alkatra, Atkinson Hyperlegible Next and Fira Code, under the SIL Open Font License;
each license is beside its font in `assets/fonts`. Mermaid draws the diagrams (MIT) and Pagefind
searches the docs (MIT).
