"""List the tilesets the public tileserver serves but must not (read-only).

Run against the PRODUCTION database only: the tileserver is shared, and another site's
database would misjudge which datasets are private or missing.

Output is one tileset key per line, then ``AUDIT-COMPLETE <n>``. A caller must see that
last line before trusting an empty list.
"""
import requests
from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from datasets.tilesets import forbidden_tilesets, served_keys


class Command(BaseCommand):
    help = "List tilesets of private, embargoed or deleted datasets/collections still served"

    def add_arguments(self, parser):
        parser.add_argument("--tileserver", default=getattr(settings, "TILEBOSS", None) or "https://tiles.whgazetteer.org")
        # The tileserver answers 403 without an allowed Origin.
        parser.add_argument("--origin", default="https://whgazetteer.org")
        parser.add_argument("--reasons", action="store_true", help="append the reason to each line")

    def handle(self, *args, **options):
        url = f"{options['tileserver'].rstrip('/')}/data.json"
        try:
            response = requests.get(url, headers={"Origin": options["origin"]}, timeout=30)
            response.raise_for_status()
            keys = served_keys(response.json())
        except (requests.RequestException, ValueError) as exc:
            raise CommandError(f"could not read the tileset list from {url}: {exc}")
        forbidden = forbidden_tilesets(keys)
        for key in sorted(forbidden):
            self.stdout.write(f"{key}\t{forbidden[key]}" if options["reasons"] else key)
        self.stdout.write(f"AUDIT-COMPLETE {len(forbidden)}")
