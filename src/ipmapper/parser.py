"""Parser for RIR delegated files."""

import ipaddress
import warnings
from collections import defaultdict, namedtuple
from datetime import date as date_type
from datetime import datetime

RIREntry = namedtuple(
    "RIREntry", ["registry", "cc", "type", "start", "value", "date", "status", "prefix"]
)

_MAX_IPV4 = 0xFFFFFFFF


class RIRParser:
    """Parser for RIR delegated extended files."""

    def __init__(self):
        self.valid_statuses = {"allocated", "assigned"}
        self.valid_types = {"ipv4", "ipv6"}

    def _ipv4_to_cidrs(self, start_ip, count):
        """Convert IPv4 start address and count to minimal CIDR blocks."""
        try:
            if not isinstance(count, int) or isinstance(count, bool) or count <= 0:
                return []
            start = ipaddress.IPv4Address(start_ip)
            start_int = int(start)
            end_int = start_int + count - 1
            if end_int > _MAX_IPV4:
                return []
            end = ipaddress.IPv4Address(end_int)
            return list(ipaddress.summarize_address_range(start, end))
        except (ValueError, TypeError) as e:
            warnings.warn(f"Error converting IPv4 {start_ip}/{count}: {e}")
            return []

    def _parse_date(self, date_field):
        """Parse date field from RIR file."""
        try:
            if date_field and date_field.isdigit() and len(date_field) == 8:
                return datetime.strptime(date_field, "%Y%m%d").date()
            return date_type(1900, 1, 1)
        except ValueError:
            return date_type(1900, 1, 1)

    def _parse_line(self, line, registry):
        """Parse a single line from RIR file."""
        line = line.strip()

        if not line or line.startswith("#"):
            return None

        parts = line.split("|")
        if len(parts) < 7:
            return None

        _, cc, type_field, start, value, date_field, status = (
            p.strip() for p in parts[:7]
        )

        if type_field not in self.valid_types or status not in self.valid_statuses:
            return None

        if len(cc) != 2 or not cc.isascii() or not cc.isalpha():
            return None

        parsed_date = self._parse_date(date_field)

        prefixes = []
        if type_field == "ipv4":
            try:
                count = int(value)
                prefixes = self._ipv4_to_cidrs(start, count)
                if not prefixes:
                    return None
            except ValueError as e:
                warnings.warn(f"Failed to parse IPv4 {start}/{value}: {e}")
                return None

        elif type_field == "ipv6":
            try:
                prefix_len = int(value)
                if not 0 <= prefix_len <= 128:
                    return None
                prefix = ipaddress.IPv6Network(f"{start}/{prefix_len}", strict=False)
                prefixes = [prefix]
            except ValueError as e:
                warnings.warn(f"Failed to parse IPv6 {start}/{value}: {e}")
                return None

        cc_upper = cc.upper()
        return [
            RIREntry(
                registry=registry,
                cc=cc_upper,
                type=type_field,
                start=start,
                value=value,
                date=parsed_date,
                status=status,
                prefix=prefix,
            )
            for prefix in prefixes
        ]

    def parse_file(self, filepath, registry):
        """Parse an RIR delegated file."""
        entries = []

        print("Parsing " + registry.upper() + " file...")

        try:
            with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
                for line_num, line in enumerate(f, 1):
                    try:
                        parsed_entries = self._parse_line(line, registry)
                        if parsed_entries:
                            entries.extend(parsed_entries)
                    except ValueError as e:
                        warnings.warn(
                            f"Error parsing line {line_num} in {registry}: {e}"
                        )
                        continue

        except OSError as e:
            print("Failed to parse file " + str(filepath) + ": " + str(e))
            return []

        print("  Parsed " + str(len(entries)) + " entries from " + registry.upper())
        return entries

    def parse_all_files(self, rir_files):
        """Parse all RIR files and return combined entries."""
        all_entries = []

        for registry, filepath in rir_files.items():
            entries = self.parse_file(filepath, registry)
            all_entries.extend(entries)

        print("\nTotal parsed entries: " + str(len(all_entries)))
        return all_entries

    def deduplicate_entries(self, entries):
        """Deduplicate overlapping entries."""
        print("Deduplicating entries...")

        prefix_groups = defaultdict(list)
        for entry in entries:
            prefix_groups[entry.prefix].append(entry)

        deduplicated = []
        conflicts = []

        for prefix, group in prefix_groups.items():
            if len(group) == 1:
                deduplicated.append(group[0])
            else:
                sorted_group = sorted(
                    group, key=lambda x: (-x.date.toordinal(), x.registry)
                )

                country_codes = {entry.cc for entry in group}
                if len(country_codes) > 1:
                    conflicts.append(
                        {
                            "prefix": str(prefix),
                            "entries": [(e.registry, e.cc, e.date) for e in group],
                            "chosen": (
                                sorted_group[0].registry,
                                sorted_group[0].cc,
                                sorted_group[0].date,
                            ),
                        }
                    )

                deduplicated.append(sorted_group[0])

        if conflicts:
            print(
                "  Resolved "
                + str(len(conflicts))
                + " conflicts (chose most recent, then lexicographically first registry)"
            )
            for conflict in conflicts[:5]:
                print(
                    "    "
                    + conflict["prefix"]
                    + ": "
                    + str(conflict["entries"])
                    + " -> "
                    + str(conflict["chosen"])
                )
            if len(conflicts) > 5:
                print("    ... and " + str(len(conflicts) - 5) + " more")

        print("  Deduplicated to " + str(len(deduplicated)) + " unique entries")
        return deduplicated, conflicts

    def separate_by_type(self, entries):
        """Separate entries by IPv4 and IPv6."""
        ipv4_entries = [e for e in entries if e.type == "ipv4"]
        ipv6_entries = [e for e in entries if e.type == "ipv6"]

        print("  IPv4 entries: " + str(len(ipv4_entries)))
        print("  IPv6 entries: " + str(len(ipv6_entries)))

        return ipv4_entries, ipv6_entries
