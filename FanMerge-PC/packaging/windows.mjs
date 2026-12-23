import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { createInterface } from 'node:readline/promises';
import { fileURLToPath } from 'node:url';

const APP_ID = 'FanMergeDesktop';
const packageRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

function localPaths() {
  if (process.platform !== 'win32' || process.arch !== 'x64') {
    throw new Error('Este paquete es para Windows 10/11 de 64 bits (Intel o AMD).');
  }
  if (!process.env.LOCALAPPDATA) {
    throw new Error('Windows no ha proporcionado la carpeta LOCALAPPDATA.');
  }
  const base = path.join(process.env.LOCALAPPDATA, 'FanMerge');
  return { base, app: path.join(base, 'app'), data: path.join(base, 'data') };
}

function powershell(command, extraEnv = {}, options = {}) {
  const executable = path.join(process.env.SystemRoot || 'C:\\Windows', 'System32', 'WindowsPowerShell', 'v1.0', 'powershell.exe');
  const result = spawnSync(executable, ['-NoLogo', '-NoProfile', '-NonInteractive', '-Command', command], {
    encoding: 'utf8', windowsHide: true, timeout: 35_000,
    env: { ...process.env, ...extraEnv }, ...options,
  });
  if (result.error) throw new Error(`Windows PowerShell no pudo ejecutarse: ${result.error.message}`);
  if (result.status !== 0) {
    throw new Error(result.stderr?.trim() || result.stdout?.trim() || 'Windows no pudo completar la operacion.');
  }
  return result.stdout?.trim() || '';
}

function readManifest(root) {
  const manifest = JSON.parse(fs.readFileSync(path.join(root, 'package-manifest.json'), 'utf8'));
  if (manifest.appId !== APP_ID || manifest.platform !== 'win32-x64' || !Array.isArray(manifest.files)) {
    throw new Error('El manifiesto no corresponde a FanMerge para Windows x64.');
  }
  const seen = new Set();
  for (const file of manifest.files) {
    if (typeof file.path !== 'string' || !file.path || file.path.includes('\\') || file.path.startsWith('/') || file.path.split('/').some(part => !part || part === '.' || part === '..' || part.includes(':'))) {
      throw new Error('El paquete contiene una ruta de archivo no valida.');
    }
    const key = file.path.toLowerCase();
    if (seen.has(key) || !/^[a-f0-9]{64}$/.test(file.sha256) || !Number.isSafeInteger(file.bytes) || file.bytes < 0) {
      throw new Error('El manifiesto de archivos no es valido.');
    }
    seen.add(key);
  }
  for (const required of ['runtime/node.exe', 'runtime/LICENSE-nodejs.txt', 'server.mjs', 'schema.sql', 'ui/index.html', 'packaging/windows.mjs', 'FanMerge.cmd', 'Instalar-FanMerge.cmd', 'Cerrar-FanMerge.cmd', 'Desinstalar-FanMerge.cmd', 'FanMerge.ico', 'GUIA-WINDOWS.txt', 'THIRD-PARTY-NOTICES.txt']) {
    if (!seen.has(required.toLowerCase())) throw new Error(`El paquete esta incompleto: falta ${required}.`);
  }
  return manifest;
}

function verifyPackage(root) {
  const manifest = readManifest(root);
  for (const entry of manifest.files) {
    const filename = path.join(root, ...entry.path.split('/'));
    const stat = fs.lstatSync(filename);
    if (!stat.isFile() || stat.size !== entry.bytes) throw new Error(`Archivo incompleto: ${entry.path}. Extrae otra vez el ZIP.`);
    const hash = createHash('sha256').update(fs.readFileSync(filename)).digest('hex');
    if (hash !== entry.sha256) throw new Error(`Archivo modificado o incompleto: ${entry.path}. Extrae otra vez el ZIP.`);
  }
  return manifest;
}

function runningInstalledProcesses(app) {
  return powershell(
    "$ErrorActionPreference='Stop'; $wanted=Join-Path $env:FANMERGE_APP_DIR 'runtime\\node.exe'; @(Get-CimInstance Win32_Process -Filter \"Name='node.exe'\" | Where-Object { $_.ProcessId -ne [int]$env:FANMERGE_CALLER_PID -and $_.ExecutablePath -and [String]::Equals($_.ExecutablePath,$wanted,[StringComparison]::OrdinalIgnoreCase) } | ForEach-Object { $_.ProcessId }) -join ','",
    { FANMERGE_APP_DIR: app, FANMERGE_CALLER_PID: String(process.pid) },
  );
}

function ensureNotRunning(app) {
  if (runningInstalledProcesses(app)) {
    throw new Error('FanMerge sigue funcionando. Abre "Cerrar FanMerge" en Inicio o ejecuta Cerrar-FanMerge.cmd y vuelve a intentarlo.');
  }
}

function createShortcuts(app) {
  powershell(
    "$ErrorActionPreference='Stop'; $app=$env:FANMERGE_APP_DIR; $shell=New-Object -ComObject WScript.Shell; $desktop=[Environment]::GetFolderPath('Desktop'); $menu=Join-Path ([Environment]::GetFolderPath('Programs')) 'FanMerge'; New-Item -ItemType Directory -Path $menu -Force | Out-Null; function Add-Link($link,$target,$description,$style) { $s=$shell.CreateShortcut($link); $s.TargetPath=(Join-Path $app $target); $s.WorkingDirectory=$app; $s.Description=$description; $s.WindowStyle=$style; $s.IconLocation=(Join-Path $app 'FanMerge.ico'); $s.Save() }; Add-Link (Join-Path $desktop 'FanMerge.lnk') 'FanMerge.cmd' 'Abrir FanMerge' 7; Add-Link (Join-Path $menu 'FanMerge.lnk') 'FanMerge.cmd' 'Abrir FanMerge' 7; Add-Link (Join-Path $menu 'Cerrar FanMerge.lnk') 'Cerrar-FanMerge.cmd' 'Detener el motor local y conservar la biblioteca' 7; Add-Link (Join-Path $menu 'Desinstalar FanMerge.lnk') 'Desinstalar-FanMerge.cmd' 'Desinstalar la aplicacion y conservar los datos' 1; Add-Link (Join-Path $menu 'Guia de FanMerge.lnk') 'GUIA-WINDOWS.txt' 'Leer la guia de FanMerge para Windows' 1",
    { FANMERGE_APP_DIR: app },
  );
}

function launch(app, data) {
  for (const filename of ['runtime/node.exe', 'server.mjs', 'schema.sql', 'ui/index.html']) {
    if (!fs.existsSync(path.join(app, filename))) throw new Error(`Falta ${filename}. Extrae el ZIP completo o instala FanMerge de nuevo.`);
  }
  const logs = path.join(data, 'logs');
  fs.mkdirSync(logs, { recursive: true });
  const launchId = `${new Date().toISOString().replace(/[:.]/g, '-')}-${randomUUID().slice(0, 8)}`;
  const logBase = path.join(logs, `inicio-${launchId}`);
  powershell(
    "$ErrorActionPreference='Stop'; $q=[string][char]34; $app=$env:FANMERGE_APP_DIR; $arguments=$q+(Join-Path $app 'server.mjs')+$q+' --open --data-dir '+$q+$env:FANMERGE_DATA_DIR+$q; $process=Start-Process -FilePath (Join-Path $app 'runtime\\node.exe') -ArgumentList $arguments -WorkingDirectory $app -WindowStyle Hidden -RedirectStandardOutput ($env:FANMERGE_LAUNCH_LOG+'.out.log') -RedirectStandardError ($env:FANMERGE_LAUNCH_LOG+'.err.log') -PassThru; Start-Sleep -Milliseconds 1500; $process.Refresh(); if ($process.HasExited) { $process.WaitForExit(); if ($null -ne $process.ExitCode -and $process.ExitCode -ne 0) { if (Test-Path -LiteralPath ($env:FANMERGE_LAUNCH_LOG+'.err.log')) { Get-Content -LiteralPath ($env:FANMERGE_LAUNCH_LOG+'.err.log') -Tail 16 | Write-Host }; throw ('FanMerge no pudo arrancar. Consulta '+$env:FANMERGE_LAUNCH_LOG+'.err.log') } }",
    { FANMERGE_APP_DIR: app, FANMERGE_DATA_DIR: data, FANMERGE_LAUNCH_LOG: logBase },
  );
}

function stop(app, data, flag = '--stop') {
  const result = spawnSync(path.join(app, 'runtime', 'node.exe'), [path.join(app, 'server.mjs'), flag, '--data-dir', data], {
    stdio: 'inherit', windowsHide: true, timeout: 55_000, cwd: app,
  });
  if (result.error || result.status !== 0) {
    throw new Error(result.error?.message || 'No se pudo detener el motor. Espera un momento y vuelve a intentarlo.');
  }
}

function copyVerifiedPackage(source, target, manifest) {
  fs.mkdirSync(target, { recursive: true });
  for (const entry of manifest.files) {
    const relative = entry.path.split('/');
    const destination = path.join(target, ...relative);
    fs.mkdirSync(path.dirname(destination), { recursive: true });
    fs.copyFileSync(path.join(source, ...relative), destination);
  }
  fs.copyFileSync(path.join(source, 'package-manifest.json'), path.join(target, 'package-manifest.json'));
  verifyPackage(target);
}

function install({ base, app, data }) {
  console.log('FanMerge para Windows 10/11 x64\nComprobando los archivos del paquete...');
  const manifest = verifyPackage(packageRoot);
  fs.mkdirSync(base, { recursive: true });
  const lock = path.join(base, 'install.lock');
  let lockFd;
  try { lockFd = fs.openSync(lock, 'wx'); }
  catch (error) {
    if (error.code !== 'EEXIST') throw error;
    let owner;
    try { owner = JSON.parse(fs.readFileSync(lock, 'utf8')); } catch { /* A partial lock remains busy. */ }
    if (!owner?.pid || !Number.isSafeInteger(owner.pid)) throw new Error('Otra instalacion puede estar activa. Cierra los instaladores abiertos y vuelve a intentarlo.');
    try { process.kill(owner.pid, 0); throw new Error('Ya hay una instalacion de FanMerge en curso.'); }
    catch (probe) { if (probe.code !== 'ESRCH') throw probe; }
    fs.unlinkSync(lock);
    lockFd = fs.openSync(lock, 'wx');
  }
  fs.writeFileSync(lockFd, JSON.stringify({ pid: process.pid, startedAt: new Date().toISOString() }));
  const suffix = randomUUID();
  const staging = path.join(base, `app.installing-${suffix}`);
  const backup = path.join(base, `app.previous-${suffix}`);
  let swapped = false;
  try {
    const alreadyInstalled = path.resolve(packageRoot).toLowerCase() === path.resolve(app).toLowerCase();
    if (!alreadyInstalled) {
      if (fs.existsSync(app)) readManifest(app);
      console.log('Preparando FanMerge ' + manifest.version + ' para tu cuenta de Windows...');
      copyVerifiedPackage(packageRoot, staging, manifest);
      // A portable instance may be serving the same library from a different folder.
      if (fs.existsSync(path.join(data, 'engine-state.json'))) {
        console.log('Cerrando el motor anterior con su biblioteca local...');
        stop(packageRoot, data, '--stop-for-update');
      }
      if (fs.existsSync(app)) ensureNotRunning(app);
      if (fs.existsSync(app)) fs.renameSync(app, backup);
      try { fs.renameSync(staging, app); swapped = true; }
      catch (error) {
        if (fs.existsSync(backup) && !fs.existsSync(app)) fs.renameSync(backup, app);
        throw error;
      }
    }
    createShortcuts(app);
    if (swapped && fs.existsSync(backup)) fs.rmSync(backup, { recursive: true, force: true });
    console.log(`Instalacion completada. Encontraras FanMerge en el escritorio y en Inicio.\nTu biblioteca se guarda en: ${data}`);
    launch(app, data);
  } finally {
    if (fs.existsSync(staging)) fs.rmSync(staging, { recursive: true, force: true });
    fs.closeSync(lockFd);
    fs.unlinkSync(lock);
  }
}

async function prepareUninstall({ app, data }) {
  if (!fs.existsSync(path.join(app, 'package-manifest.json'))) {
    console.log('No hay una instalacion de FanMerge en esta cuenta. Para quitar la copia portable, cierra FanMerge y elimina su carpeta.');
    return 2;
  }
  readManifest(app);
  console.log(`Se quitara la aplicacion y sus accesos directos.\nTu biblioteca y tus datos se conservaran en: ${data}`);
  const input = createInterface({ input: process.stdin, output: process.stdout });
  const answer = await input.question('Quieres desinstalar FanMerge? [s/N] ');
  input.close();
  if (!['s', 'si', 'sí'].includes(answer.trim().toLowerCase())) {
    console.log('Desinstalacion cancelada.');
    return 2;
  }
  stop(app, data);
  ensureNotRunning(app);
  return 0;
}

try {
  const paths = localPaths();
  switch (process.argv[2]) {
    case 'install': install(paths); break;
    case 'launch': launch(packageRoot, paths.data); break;
    case 'stop': stop(packageRoot, paths.data); break;
    case 'uninstall-prepare': process.exitCode = await prepareUninstall(paths); break;
    default: throw new Error('Accion no reconocida. Abre FanMerge.cmd o Instalar-FanMerge.cmd.');
  }
} catch (error) {
  console.error(`\nFanMerge: ${error.message}`);
  process.exitCode = 1;
}
