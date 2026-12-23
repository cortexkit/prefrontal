"""Check Windows release PE images without loading them or using an SDK."""

import re
import struct


MACHINES = {"windows-x64": 0x8664, "windows-arm64": 0xAA64}
IMPORT_NAME = re.compile(rb"[\w.-]+\.(?:dll|exe)", re.IGNORECASE | re.ASCII)
VC_RUNTIME = re.compile(r"(?:vcruntime|msvcp|msvcr|concrt|vccorlib|vcomp).*\.dll")
INBOX_VC_NAMES = {"msvcrt.dll", "msvcp_win.dll"}


class PEImports:
    """Read the import metadata; this is not a general PE loader."""

    def __init__(self, data, target):
        self.data = data
        if data[:2] != b"MZ":
            raise ValueError("missing PE DOS signature")
        pe_offset, = self.unpack("<I", 0x3C)
        if pe_offset < 64 or data[pe_offset:pe_offset + 4] != b"PE\0\0":
            raise ValueError("invalid PE signature or offset")
        machine, section_count, _, _, _, optional_size, flags = self.unpack("<HHIIIHH", pe_offset + 4)
        if machine != MACHINES[target]:
            raise ValueError(f"PE machine {machine:#06x} does not match {target} ({MACHINES[target]:#06x})")
        if not flags & 0x0002 or flags & 0x2000:
            raise ValueError("unexpected PE executable characteristics")
        if not 1 <= section_count <= 96:
            raise ValueError("invalid PE section count")

        optional = pe_offset + 24
        sections = optional + optional_size
        if optional_size < 112 or self.unpack("<H", optional)[0] != 0x20B:
            raise ValueError("expected a PE32+ optional header")
        image_size, header_size = self.unpack("<II", optional + 56)
        if not sections + section_count * 40 <= header_size <= min(image_size, len(data)):
            raise ValueError("invalid PE header size")
        count, = self.unpack("<I", optional + 108)
        if count > 16 or optional_size != 112 + count * 8:
            raise ValueError("invalid PE data directory count or size")
        self.directories = [self.unpack("<II", optional + 112 + n * 8) for n in range(count)]

        self.sections = []
        for n in range(section_count):
            virtual_size, rva, raw_size, offset = self.unpack("<IIII", sections + n * 40 + 8)
            end = rva + max(virtual_size, raw_size)
            if not header_size <= rva < end <= image_size:
                raise ValueError("invalid PE virtual section range")
            if raw_size and not header_size <= offset < offset + raw_size <= len(data):
                raise ValueError("invalid PE raw section range")
            self.sections.append((rva, end, offset, raw_size))
        raw_ranges = [(offset, offset + size) for _, _, offset, size in self.sections if size]
        virtual_ranges = [(rva, end) for rva, end, _, _ in self.sections]
        for ranges in (sorted(raw_ranges), sorted(virtual_ranges)):
            if any(end > start for (_, end), (start, _) in zip(ranges, ranges[1:])):
                raise ValueError("overlapping PE sections")

    def unpack(self, layout, offset):
        if not 0 <= offset <= len(self.data) - struct.calcsize(layout):
            raise ValueError("truncated PE metadata")
        return struct.unpack_from(layout, self.data, offset)

    def span(self, rva, size):
        # A structure must fit in one file-backed section, not in virtual
        # zero-fill, alignment gaps, another section, or an overlay.
        for start, _, offset, raw_size in self.sections:
            if start <= rva and rva + size <= start + raw_size:
                return offset + rva - start, offset + raw_size
        raise ValueError(f"PE RVA {rva:#x} (size {size:#x}) is not file-backed")

    def module_name(self, rva):
        start, end = self.span(rva, 1)
        terminator = self.data.find(b"\0", start, end)
        if terminator < 0 or not IMPORT_NAME.fullmatch(self.data[start:terminator]):
            raise ValueError("invalid or unterminated PE import module name")
        return self.data[start:terminator].decode("ascii")

    def embeds(self, payload):
        # An overlay is not mapped into the running executable.
        return any(self.data.find(payload, offset, offset + raw_size) >= 0
                   for _, _, offset, raw_size in self.sections if raw_size)

    def imported_modules(self, *, delay):
        index, layout = (13, "<8I") if delay else (1, "<5I")
        kind = "delay import" if delay else "direct import"
        if index >= len(self.directories) or self.directories[index] == (0, 0):
            return []
        rva, size = self.directories[index]
        stride = struct.calcsize(layout)
        if not rva or size < stride:
            raise ValueError(f"invalid PE {kind} directory")
        start, _ = self.span(rva, size)
        names = []
        for offset in range(start, start + size - stride + 1, stride):
            descriptor = self.unpack(layout, offset)
            if not any(descriptor):
                return names
            if delay:
                attributes, name, handle, iat, ilt, _, _, _ = descriptor
                # Modern MSVC images store RVAs, not legacy 32-bit addresses.
                if attributes != 1:
                    raise ValueError("unsupported PE delay import attributes")
                # The loader writes the module handle; it can start in zero-fill.
                if not any(start <= handle and handle + 8 <= end for start, end, _, _ in self.sections):
                    raise ValueError("invalid PE delay import module handle RVA")
                self.span(ilt, 8)
            else:
                ilt, _, _, name, iat = descriptor
                if ilt:
                    self.span(ilt, 8)
            self.span(iat, 8)
            names.append(self.module_name(name))
        raise ValueError(f"unterminated PE {kind} directory")


def non_inbox_runtime(module):
    # Retail UCRT and its API sets ship with Windows. Debug UCRT does not.
    name = module.lower()
    return name == "ucrtbased.dll" or (name not in INBOX_VC_NAMES and VC_RUNTIME.fullmatch(name) is not None)


def check(data, target, label):
    try:
        image = PEImports(data, target)
        forbidden = []
        for delay in (False, True):
            kind = "delay import" if delay else "direct import"
            forbidden.extend(f"{module} ({kind})" for module in image.imported_modules(delay=delay)
                             if non_inbox_runtime(module))
        if forbidden:
            raise ValueError(f"non-inbox VC runtime imports: {', '.join(forbidden)}")
    except ValueError as error:
        raise ValueError(f"{label}: {error}") from error
    print(f"{label}: {target} PE32+ has no non-inbox VC runtime imports")
    return image
