"""Minimal PEP 517 wheel builder: no build-time downloads or dependencies."""
from pathlib import Path
import base64
import csv
import hashlib
import io
import zipfile

NAME='runtime_orchestrator-0.1.0'
DIST=NAME+'.dist-info'
def build_wheel(wheel_directory,config_settings=None,metadata_directory=None):
    target=Path(wheel_directory)/(NAME+'-py3-none-any.whl')
    files={str(p.relative_to(Path(__file__).parent)):p.read_bytes() for p in (Path(__file__).parent/'runtime_orchestrator').glob('*.py')}
    files[DIST+'/METADATA']=b'Metadata-Version: 2.1\nName: runtime-orchestrator\nVersion: 0.1.0\nRequires-Python: >=3.10\nLicense: Apache-2.0\n'
    files[DIST+'/WHEEL']=b'Wheel-Version: 1.0\nGenerator: runtime-orchestrator\nRoot-Is-Purelib: true\nTag: py3-none-any\n'
    files[DIST+'/entry_points.txt']=b'[console_scripts]\nruntime-orchestrator = runtime_orchestrator.__main__:main\n'
    rows=[]
    with zipfile.ZipFile(target,'w',zipfile.ZIP_DEFLATED) as wheel:
        for name,data in files.items():
            wheel.writestr(name,data)
            rows.append((name,'sha256='+base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b'=').decode(),str(len(data))))
        rows.append((DIST+'/RECORD','',''))
        stream=io.StringIO(); csv.writer(stream).writerows(rows); wheel.writestr(DIST+'/RECORD',stream.getvalue())
    return target.name
