# Contribuir a FanMerge

Para reproducir un problema, empieza con la [historia de ejemplo](ejemplos/El-tren-de-las-cinco.html). En una incidencia indica la versión de FanMerge, sistema operativo, navegador, pasos, resultado esperado y resultado observado. Para un problema en un sitio, basta con el dominio, el tipo de página y un ejemplo sintético que muestre su estructura. Evita publicar textos ajenos, credenciales, enlaces de sesión o archivos de tu biblioteca.

## Desarrollo

Con Node.js 24, ejecuta `npm start` en la raíz. En otra terminal, usa `npm stop` para cerrar el motor. Si quieres un perfil separado del de uso diario, usa el mismo directorio en ambos comandos.

```sh
node FanMerge-PC/server.mjs --data-dir ./data/prueba --open
node FanMerge-PC/server.mjs --data-dir ./data/prueba --stop
```

| Ruta | Función |
| --- | --- |
| `FanMerge-PC/server.mjs` | Servidor local, rutas de la biblioteca, importación, análisis y cola de capítulos |
| `FanMerge-PC/schema.sql` | Tablas de SQLite |
| `FanMerge-PC/chapter-updates.mjs` | Detección de nuevas entregas |
| `FanMerge-PC/Lector-WebNovel/` y `webnovel-tab.mjs` | Complemento opcional y comunicación con la pestaña |
| `FanMerge-PC/reading-docx.mjs` y `export-worker.mjs` | Documentos y trabajo de exportación |
| `FanMerge-PC/local-reading.mjs`, `turbo.mjs` y `turbo.py` | Traducción opcional |
| `FanMerge-PC/ui/` | Panel de lectura, recursos compilados e importador |

Esta publicación parte de los archivos de ejecución de la versión 0.8.20. El servidor combina secciones propias con dependencias empaquetadas. La carpeta `ui/assets` conserva los archivos compilados de la interfaz. De momento no hay una receta para regenerarlos desde sus fuentes originales. Al añadir funciones, separa la lógica en módulos legibles y añade pruebas con datos sintéticos.

## Pruebas

Ejecuta `npm test`. El transporte simulado comprueba el tratamiento del índice y los capítulos sin consultar una plataforma real. Al modificar un conector, añade casos para capítulos incompletos o restringidos. Al modificar una exportación, comprueba también la numeración y los acentos. Consulta [el alcance de las pruebas](docs/pruebas.md).

## Preparar el paquete de Windows

1. Descarga el [ZIP de Node.js 24.22.3 para Windows x64](https://nodejs.org/dist/v24.22.3/node-v24.22.3-win-x64.zip) y verifica el archivo con las [sumas publicadas](https://nodejs.org/dist/v24.22.3/SHASUMS256.txt). Extrae el ZIP en una carpeta separada.
2. Si añadiste archivos de ejecución, actualiza la lista explícita de [archivos del paquete](scripts/windows-files.json). Antes de construir, mueve cualquier paquete anterior fuera de `dist/FanMerge-PC`.
3. Ejecuta el siguiente comando desde la raíz sustituyendo la ruta por la carpeta que contiene `node.exe` y `LICENSE`.

```sh
npm run build:win -- "C:\Node\node-v24.22.3-win-x64"
```

4. El script comprueba el ejecutable con la suma fijada, incorpora licencias y ejemplo y genera `dist/FanMerge-PC/package-manifest.json`. Comprime la carpeta `FanMerge-PC` de `dist` completa, sin datos personales ni archivos de desarrollo.
5. Antes de recomendar una compilación estable, prueba la apertura, el instalador, los accesos directos, una actualización y la conservación de la biblioteca en Windows.

Puedes proponer mejoras con una solicitud de cambios que explique el problema, la solución y las pruebas realizadas. Mantén los avisos de las dependencias y las restricciones de acceso de cada fuente.
