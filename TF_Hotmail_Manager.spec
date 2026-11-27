# -*- mode: python ; coding: utf-8 -*-
from PyInstaller.utils.hooks import collect_submodules

hiddenimports = []
hiddenimports += collect_submodules('manager')

a = Analysis(
    ['manager/main.py'],
    pathex=['.', 'manager'],
    binaries=[],
    datas=[
        ('manager/config/docker_manager.json', 'config'),
        ('manager/config/workers.json', 'config'),
        ('manager/config/worker_service.json', 'config'),
    ],
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[
        'playwright', 'numpy', 'pandas', 'scipy', 'matplotlib', 'tkinter',
        'DrissionPage', 'DrissionRecord', 'PIL', 'IPython', 'pytest',
        'unittest', 'pydoc', 'doctest', 'sqlite3',
        'PyQt5.QtQml', 'PyQt5.QtQuick', 'PyQt5.QtWebEngine', 'PyQt5.QtMultimedia',
        'PyQt5.QtNetwork', 'PyQt5.QtSql', 'PyQt5.QtSvg', 'PyQt5.QtPrintSupport',
        'PyQt5.QtTest', 'PyQt5.QtXml', 'PyQt5.QtDesigner', 'PyQt5.QtHelp',
    ],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name='TF_Hotmail_Manager',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    runtime_tmpdir=None,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
)
