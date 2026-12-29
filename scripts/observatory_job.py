"""Bind the Windows observatory demo process tree to a kill-on-close Job Object."""

from __future__ import annotations

import ctypes
import sys
import threading

__all__ = ["protect_demo_children"]

_LOCK = threading.Lock()
_JOB_HANDLE: int | None = None

if sys.platform == "win32":
    from ctypes import wintypes

    _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
    _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000

    class _SecurityAttributes(ctypes.Structure):
        _fields_ = (
            ("nLength", wintypes.DWORD),
            ("lpSecurityDescriptor", wintypes.LPVOID),
            ("bInheritHandle", wintypes.BOOL),
        )

    class _JobObjectBasicLimitInformation(ctypes.Structure):
        _fields_ = (
            ("PerProcessUserTimeLimit", wintypes.LARGE_INTEGER),
            ("PerJobUserTimeLimit", wintypes.LARGE_INTEGER),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        )

    class _IoCounters(ctypes.Structure):
        _fields_ = (
            ("ReadOperationCount", ctypes.c_uint64),
            ("WriteOperationCount", ctypes.c_uint64),
            ("OtherOperationCount", ctypes.c_uint64),
            ("ReadTransferCount", ctypes.c_uint64),
            ("WriteTransferCount", ctypes.c_uint64),
            ("OtherTransferCount", ctypes.c_uint64),
        )

    class _JobObjectExtendedLimitInformation(ctypes.Structure):
        _fields_ = (
            ("BasicLimitInformation", _JobObjectBasicLimitInformation),
            ("IoInfo", _IoCounters),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        )

    def _load_kernel32() -> ctypes.WinDLL:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

        kernel32.CreateJobObjectW.argtypes = [
            ctypes.POINTER(_SecurityAttributes),
            wintypes.LPCWSTR,
        ]
        kernel32.CreateJobObjectW.restype = wintypes.HANDLE

        kernel32.SetInformationJobObject.argtypes = [
            wintypes.HANDLE,
            ctypes.c_int,
            wintypes.LPVOID,
            wintypes.DWORD,
        ]
        kernel32.SetInformationJobObject.restype = wintypes.BOOL

        kernel32.GetCurrentProcess.argtypes = []
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE

        kernel32.AssignProcessToJobObject.argtypes = [
            wintypes.HANDLE,
            wintypes.HANDLE,
        ]
        kernel32.AssignProcessToJobObject.restype = wintypes.BOOL

        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL

        return kernel32

    def _create_and_assign_job() -> int:
        kernel32 = _load_kernel32()

        security_attributes = _SecurityAttributes(
            nLength=ctypes.sizeof(_SecurityAttributes),
            lpSecurityDescriptor=None,
            bInheritHandle=0,
        )
        job = kernel32.CreateJobObjectW(ctypes.byref(security_attributes), None)
        if not isinstance(job, int) or job == 0:
            err = ctypes.get_last_error()
            raise RuntimeError(
                f"CreateJobObjectW failed with Win32 error {err}"
            ) from ctypes.WinError(err)

        info = _JobObjectExtendedLimitInformation()
        info.BasicLimitInformation.LimitFlags = _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not kernel32.SetInformationJobObject(
            job,
            _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
            ctypes.byref(info),
            ctypes.sizeof(info),
        ):
            err = ctypes.get_last_error()
            kernel32.CloseHandle(job)
            raise RuntimeError(
                f"SetInformationJobObject failed with Win32 error {err}"
            ) from ctypes.WinError(err)

        current_process = kernel32.GetCurrentProcess()
        if not kernel32.AssignProcessToJobObject(job, current_process):
            err = ctypes.get_last_error()
            kernel32.CloseHandle(job)
            raise RuntimeError(
                f"AssignProcessToJobObject failed with Win32 error {err}"
            ) from ctypes.WinError(err)

        return job

    def protect_demo_children() -> None:
        """Assign the current process to a private kill-on-close Windows Job Object.

        The non-inheritable handle is kept globally for the lifetime of the process
        and is intentionally never closed after assignment. Subsequent child
        processes inherit membership automatically, so the OS terminates the whole
        process tree if this process exits.
        """
        global _JOB_HANDLE
        with _LOCK:
            if _JOB_HANDLE is not None:
                return
            _JOB_HANDLE = _create_and_assign_job()

else:

    def protect_demo_children() -> None:
        """No-op on non-Windows platforms."""
        return None
