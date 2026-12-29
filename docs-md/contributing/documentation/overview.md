# Documentation

*How MageML's documentation is written, how to see a change before you send it, and where it is published.*

The documentation is text: MDX files (Markdown with a few components) in the
[`docs` folder](https://github.com/jospablo777/mage-ml/tree/main/docs) of the repository. The
same files are read in two places:

| Where | Made by |
| --- | --- |
| [The site](https://jospablo777.github.io/mage-ml/docs/), with search | `website/build.py`, when a change reaches `main` |
| [GitHub](https://github.com/jospablo777/mage-ml/blob/main/docs-md/README.md), as plain Markdown | `scripts/docs/export_markdown.py`, which writes `docs-md/`; you run it and commit the result |

Edit the files in `docs`, never those in `docs-md`.

## Fix a page in your browser

Every page of the site ends with **Edit this page**. It opens the file on GitHub, where you can
change it and open a pull request. This is enough for a typo or a wrong sentence; whoever merges
it writes `docs-md/` again.

## Work on your machine

Clone the repository and install [uv](https://docs.astral.sh/uv/) and Node. Then build the site
and open the address it prints:

```bash
npm ci --prefix website
uv run --only-group website python website/build.py --serve
```

After a change, run the second command again without `--serve` in another terminal and reload the
page. The build takes a few seconds, and it stops on a link or an anchor that leads nowhere.

Before you open the pull request, write `docs-md/` and check the links as CI does:

```bash
uv run --no-sync python scripts/docs/export_markdown.py
(cd docs && npx --yes mint@4.2.1065 broken-links)
```

## Add a page

1. Write the file in the folder of its subject, with its title and description at the top:

   ```mdx
   ---
   title: "Rust blocks"
   sidebarTitle: "Rust"
   description: "Write blocks in Rust with Polars: loaders, transformers, exporters and tests."
   ---
   ```

2. Add its path to `docs/docs.json`, in the group of `navigation.tabs` where it belongs. The path
   starts in `docs` and has no extension: `guides/blocks/rust-blocks`.
3. If it takes the place of a page that existed, add the old address to `redirects` in the same
   file.

Link to other pages from the root of `docs` and without the extension,
`[Rust blocks](/guides/blocks/rust-blocks)`, and to a heading with its anchor,
`/guides/blocks/rust-blocks#tests`.

## Components

These work on the site and on GitHub:

| Component | For |
| --- | --- |
| `<Note>`, `<Tip>`, `<Info>`, `<Check>`, `<Warning>` | A paragraph that must be seen |
| `<Steps>` and `<Step title="…">` | A procedure |
| `<Tabs>` and `<Tab title="…">`, `<CodeGroup>` | The same thing in several languages or systems |
| `<Accordion title="…">` | Details that most readers skip |
| `<Card title="…" href="…">`, `<CardGroup>` | Links to where the reader goes next |
| `<ParamField>`, `<ResponseField>` | The fields of an API or of a function |
| `<Frame caption="…">` | An image with its caption |
| ` ```mermaid ` | A diagram |

## Images

An image shows something that the text can't: a capture of MageML or a diagram. Leave out
decoration, pictures made with an AI generator, and frames of films, games or memes.

Put them in `docs/images`, and write their path from the root of `docs`:
`/images/diagrams/compiled-chains.light.svg`. A diagram has a light and a dark version, and a
`<Frame>` shows the one of the reader's theme:

```mdx
<Frame caption="A pandas block, a compiled chain of Rust blocks and an R chain">
  <img className="block dark:hidden" src="/images/diagrams/compiled-chains.light.svg" alt="…" />
  <img className="hidden dark:block" src="/images/diagrams/compiled-chains.dark.svg" alt="…" />
</Frame>
```

Say in `alt` what the image shows. The site leaves out images that other sites host, because
loading them would tell those sites who reads the documentation.

## Write it

- Say first what the reader can do with it, then how. One idea per paragraph.
- Show a complete example that runs, with what it prints.
- A number has its method: what was measured, on what machine, and when it does not help.
- Instructions use uv.

For a new section, open an [issue](https://github.com/jospablo777/mage-ml/issues) first, so that
we agree on where it goes.
