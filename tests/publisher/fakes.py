"""
Fakes for the publisher tests: a MinIO client and a Databricks CLI 
"""

import json
import subprocess
from pathlib import PurePosixPath

class FakeObject:
    def __init__(self, object_name, size):
        self.object_name = object_name
        self.size = size
        self.is_dir=False

class FakeMinIO:
    """
    objects:{object_name:bytes}
    """
    def __init__(self, objects):
        self.objects= dict(objects)

    def list_objects(self, bucket_name, prefix="", recursive=True):
        return [
            FakeObject(name, len(data))
            for name, data in sorted(self.objects.items())
            if name.startswith(prefix)
        ]

    def download_file(self, bucket_name, object_name, file_path):
        with open(file_path, "wb") as f:
            f.write(self.objects[object_name])

class FakeCLI:
    """
    Stands in for subprocess.run, when the publisher calls `databricks`.
    """
    def __init__(self, volume_root="/Volumes/eu_cap_subsidy/silver/silver_landing"):
        self.dirs ={"/", "/Volumes", volume_root}
        parent= PurePosixPath(volume_root)
        while str(parent) != "/":
            self.dirs.add(str(parent))
            parent = parent.parent
        self.files={}
        self.calls= []
        self.size_shift= 0
        self.fail_on=None

    @staticmethod
    def _path(arg):
        return arg[len("dbfs:"):] if arg.startswith("dbfs:") else arg

    def _error(self, command, message):
        return subprocess.CalledProcessError(1, command, output="", stderr=message)
    
    def __call__(self, command, check=True, capture_output=True, text=True):
        self.calls.append(list(command))
        args= [a for a in command[1:]]
        if "--profile" in args:
            index= args.index("--profile")
            del args[index:index+2]
        verb= tuple(args[:2])
        if self.fail_on and verb==self.fail_on:
            raise self._error(command, "simulated failure")

        if verb == ("fs", "mkdir"):
            path= PurePosixPath(self._path(args[2]))
            while str(path)!="/":
                self.dirs.add(str(path))
                path= path.parent
            return subprocess.CompletedProcess(command, 0, "", "")
        if verb == ("fs", "ls"):
            directory= self._path(args[2]).rstrip("/")
            if directory not in self.dirs:
                raise self._error(command, f"no such directory: {directory}")
            items=[]
            for sub in sorted(self.dirs):
                if sub != directory and str(PurePosixPath(sub).parent)==directory:
                    items.append({"name": PurePosixPath(sub).name, "is_directory":True, "size":0})
            for file_path, size in sorted(self.files.items()):
                if str(PurePosixPath(file_path).parent)==directory:
                    items.append({"name":PurePosixPath(file_path).name, "is_directory":False, "size":size})
            return subprocess.CompletedProcess(command, 0, json.dumps(items), "")
        
        if verb == ("fs", "cp"):
            source, target= args[2], self._path(args[3])
            overwrite= "--overwrite" in args
            if str(PurePosixPath(target).parent) not in self.dirs:
                raise self._error(command, f"no such directory: {PurePosixPath(target).parent}")
            if target in self.files and not overwrite:
                raise self._error(command, f"file exists: {target}")
            with open(source, "rb") as f:
                size= len(f.read())
            self.files[target]= size + self.size_shift
            return subprocess.CompletedProcess(command, 0, "", "")
        
        
        raise AssertionError(f"unexpected CLI call: {command}")