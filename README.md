<img src="FanMerge-PC/ui/fanmerge-mark.svg" alt="" width="56">

# FanMerge

**Guarda fanfics y novelas por capítulos en tu PC y léelos sin conexión.** FanMerge reúne el índice, el texto y las novedades de cada historia en una biblioteca local. La interfaz está en español.

[Descargas para Windows](https://github.com/yohelgarcia875-rgb/FanMerge/releases) · [English](docs/README.en.md) · [Guía de Windows](FanMerge-PC/GUIA-WINDOWS.txt) · [Cómo contribuir](CONTRIBUTING.md)

**0.8.20-preview** · Windows 10 y 11 de 64 bits (Intel o AMD) · [Licencia MIT](LICENSE)

## ¿En qué te ayuda?

Imagina que te pasan el enlace del capítulo 27 de una novela. Si la fuente ofrece un índice compatible, FanMerge te deja revisar la historia desde el principio y guardar los capítulos públicos que tienes permiso de descargar. Cuando el autor publica el 28, puedes añadirlo a la misma obra y exportar un libro actualizado.

| Para… | Usa… |
| --- | --- |
| Leer durante un viaje | Guarda los capítulos antes de salir y ábrelos en **Mi biblioteca** sin conexión. |
| Seguir una historia en curso | Revisa **Capítulos nuevos** y pulsa **Descargar nuevos**. |
| Pasar la historia al teléfono o a un lector electrónico | Exporta un archivo EPUB con el índice y transfiérelo al otro dispositivo. |
| Revisar tu propio manuscrito | Importa el texto y genera un Word con el índice al inicio y cada capítulo en una página nueva. |
| Escuchar un texto | Abre el documento exportado en un lector de voz externo compatible. FanMerge ofrece lectura en pantalla. |

## Primera lectura en dos minutos

1. En [Versiones](https://github.com/yohelgarcia875-rgb/FanMerge/releases), abre los archivos adjuntos de la versión preliminar y descarga **FanMerge-PC-0.8.20-preview-Windows-x64.zip**. Los archivos automáticos *Source code* requieren tener Node.js instalado.
2. Extrae todo el ZIP. Para probar la aplicación, abre **FanMerge.cmd**. Para instalarla en tu cuenta de Windows y crear accesos directos, ejecuta **Instalar-FanMerge.cmd**.
3. Elige **Añadir historia → Desde un archivo**. Abre [El tren de las cinco](ejemplos/El-tren-de-las-cinco.html) desde la carpeta `ejemplos` del paquete. Confirma que la vista previa muestra dos capítulos y guarda la historia.
4. En **Mi biblioteca**, selecciona la obra y pulsa **Leer historia**. Usa **A−** y **A+** para ajustar la letra o **Modo noche** para cambiar el fondo. Pulsa **Siguiente** para llegar al segundo capítulo y **Anterior** para regresar.

La ventana usa tu navegador y se conecta a un motor que funciona en tu equipo. Si cierras la ventana, el motor puede seguir activo. Para detenerlo, usa **Motor de PC → Apagar motor** o **Cerrar-FanMerge.cmd**.

## Cómo descargar un fanfic desde un enlace

1. **Comprueba el permiso.** Usa obras propias o historias cuya descarga autoricen el autor y la plataforma. La visibilidad pública por sí sola no equivale a permiso para redistribuir una obra.
2. **Pega el enlace.** En **Añadir historia → Desde un enlace**, pega la portada, el catálogo o un capítulo de una fuente compatible. Confirma el permiso y pulsa **Analizar enlace**.
3. **Revisa el índice.** Verifica el título, el orden y los capítulos disponibles. Si el índice está incompleto, usa **Continuar índice** cuando esté disponible. Algunas páginas solo permiten seguir los enlaces de un capítulo al siguiente.
4. **Guarda la historia.** El motor procesa la cola por capítulos, extrae los párrafos y registra el progreso en SQLite. Puedes pausar y reanudar la tarea. Si falta un capítulo, el lector te avisa antes de saltar el hueco.
5. **Comprueba las novedades.** Con el motor activo y sin pausar, FanMerge revisa los índices de las obras enlazadas aproximadamente cada seis horas. Puedes descargar las novedades y volver a exportar el libro. Los archivos locales no se actualizan por esta vía.

WebNovel tiene lectura directa y un [complemento opcional para Edge o Chrome](FanMerge-PC/Lector-WebNovel) que conecta el panel con una pestaña del navegador. Con el complemento, mantén el panel abierto. La compatibilidad cambia según la página. Si el sitio restringe el acceso, respeta el aviso y conserva lo que ya se guardó. El programa no está diseñado para abrir capítulos privados, de pago o protegidos.

## Archivos, traducción y privacidad

- **Importar.** Puedes pegar texto o cargar TXT, HTML, EPUB sin cifrar y copias JSON de FanMerge. Un TXT largo se divide por tamaño. Para definir capítulos en HTML, usa un elemento `<article data-chapter="1">` por capítulo, como en el cuento de muestra.
- **Exportar.** Elige EPUB para leer, DOCX para editar, Markdown para trabajar con texto o JSON para conservar una copia. También puedes reunir varias obras en una antología EPUB.
- **Traducir.** En **Exportar → Word · DOCX** puedes buscar modelos locales y traducir al español por capítulos. Turbo admite inglés, chino y japonés y requiere Python 3.11 x64 y modelos adicionales. También puedes configurar Ollama. La instalación de modelos requiere internet y espacio en disco. Revisa las condiciones de cada modelo antes de usarlo.
- **Guardar.** La biblioteca de Windows está en `%LOCALAPPDATA%\FanMerge\data`. La aplicación consulta los sitios de las obras enlazadas para descargar o comprobar novedades. No publiques tu carpeta de datos, sesiones, copias personales ni capítulos en los informes de errores.

## Ejecutar desde el código

Con Node.js 24, abre una terminal en la raíz del proyecto. El motor y la interfaz ya incluyen las dependencias de ejecución necesarias.

```sh
npm start
```

En otra terminal de la misma carpeta puedes ejecutar `npm stop`. Usa `npm test` para comprobar el motor, la importación y las exportaciones con datos ficticios. Consulta las [instrucciones de desarrollo y empaquetado](CONTRIBUTING.md).

## Estado y licencia

La versión preliminar incluye el servidor JavaScript, los módulos de lectura y exportación, el complemento y los archivos web ya compilados. El paquete recuperado de esta versión no incluye el proyecto de interfaz anterior al empaquetado. Las [pruebas locales](docs/pruebas.md) no garantizan la disponibilidad de sitios externos ni sustituyen la prueba de instalación en Windows.

El código original se publica bajo [MIT](LICENSE). Las dependencias conservan sus [avisos de licencia](FanMerge-PC/licenses/THIRD-PARTY.txt). Consulta también los [componentes opcionales](FanMerge-PC/THIRD-PARTY-NOTICES.txt). Las historias pertenecen a sus respectivos autores.
