# Verificación de FanMerge 0.8.20-preview

Pruebas locales del 23 de diciembre de 2026 en Linux x64 con Node.js 24.24.0. El paquete de Windows incorpora Node.js 24.22.3 x64.

## Pruebas reproducibles

Ejecuta `npm test` en la raíz. Los siete casos usan datos ficticios y no requieren credenciales, navegador ni acceso a una obra publicada.

| Prueba | Qué se comprueba |
| --- | --- |
| Cola | Las lecturas conservan el orden de llegada y se ejecutan una por vez. |
| Esperas | El intervalo aumenta ante demoras y vuelve gradualmente al valor permitido. |
| Texto | Se manejan acentos, títulos repetidos, capítulos cortos y marcas de acceso privado. |
| Comunicación | Se prueban 1200 entregas en memoria, incluidas comprobaciones de duplicados, cancelación y caducidad. |
| Motor local | El servidor verifica sesión y origen antes de aceptar cambios. Se prueba también el cierre. |
| Catálogo y exportación | Se entra por el segundo capítulo de un catálogo simulado de tres. Se guardan los dos disponibles en orden y se excluye el bloqueado. Se consulta su texto y se generan EPUB y DOCX. |
| Historia de ejemplo | El importador web procesa el HTML de «El tren de las cinco» y devuelve dos capítulos separados. |

Al ejecutar la prueba de catálogo, puedes definir `FM_EXPORT_TEST_DIR` con la ruta de una carpeta de pruebas vacía y existente para conservar los dos documentos de muestra. Usa una carpeta sin archivos llamados `faro.epub` o `faro.docx`, ya que la prueba los sustituye.

## Comprobaciones adicionales de esta edición

Se inspeccionó el contenido XML del EPUB y del DOCX de prueba. Cada archivo contenía los 18 párrafos en orden y excluía el tercer capítulo. El paquete de Windows se contrastó con su manifiesto de tamaños y sumas SHA-256.

Estas pruebas son locales. No miden la velocidad de sitios externos ni certifican su disponibilidad. La instalación nativa de Windows, el complemento en un navegador real y la calidad de la traducción con modelos externos quedan fuera de esta verificación.
