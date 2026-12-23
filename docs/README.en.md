# FanMerge

[Español](../README.md) · [Windows downloads](https://github.com/yohelgarcia875-rgb/FanMerge/releases) · [Contributing](../CONTRIBUTING.md)

FanMerge is a local library for fanfiction and serialized novels. Save chapters you have permission to download, read them offline, and export a book for an e-reader or a word processor. The interface is in Spanish.

## Try it with a short story

1. Download **FanMerge-PC-0.8.20-preview-Windows-x64.zip** from Releases and extract the entire archive. Run **FanMerge.cmd** to try it or **Instalar-FanMerge.cmd** to create shortcuts on Windows 10 or 11 x64.
2. Select **Añadir historia → Desde un archivo** and import the two-chapter [sample story](../ejemplos/El-tren-de-las-cinco.html) in the package's `ejemplos` folder.
3. Choose **Mi biblioteca → Leer historia**. Use **A−** and **A+** to resize the text, **Modo noche** to switch to dark mode and **Siguiente** or **Anterior** to move between chapters.
4. In **Exportar**, choose EPUB for an e-reader, DOCX for editing or a compatible external text-to-speech application, Markdown for plain-text workflows or JSON for a backup. Speech synthesis is external.

## Save chapters from a link

Paste a book, catalogue or chapter URL into **Añadir historia → Desde un enlace**. Confirm permission and select **Analizar enlace**. Check the order and availability of the chapters before saving. The local queue stores progress in SQLite and can resume after a pause. A supported catalogue can lead you to the first chapter even if you start from a later one.

When running and unpaused, the engine checks eligible online indexes roughly every six hours. Select **Descargar nuevos** to add chapters and export the updated book again. Saved chapters remain available offline. Availability depends on each site. Respect site rules, authors' rights, access restrictions and rate limits.

You can also import TXT, HTML, unencrypted EPUB and FanMerge JSON backups. WebNovel has an optional browser extension. Spanish translation from English, Chinese or Japanese requires separately installed models. Reading and exporting the original text do not require those models.

## Run locally

With Node.js 24 installed, run `npm start` at the repository root. Run `npm stop` in a second terminal to close the local engine. `npm test` runs offline tests with fictional data. The source archive contains the executable JavaScript and bundled UI assets, without a Windows runtime or the original frontend build project. Windows installation still needs testing on physical hardware.

[MIT](../LICENSE) covers original code. See [third-party notices](../FanMerge-PC/licenses/THIRD-PARTY.txt) for bundled dependencies. The license does not cover imported stories.
