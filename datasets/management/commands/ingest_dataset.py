"""Ask for one dataset to be added to (or removed from) the v4 gazetteer list.

    manage.py ingest_dataset 1360
    manage.py ingest_dataset 1360 --retract
    manage.py ingest_dataset 1360 --status

One id at a time, by design. Needs DATASET_AUTO_INGEST; the Celery worker does the work.
"""
from django.core.management.base import BaseCommand, CommandError

from datasets import ingest
from datasets.models import DatasetIngestion


class Command(BaseCommand):
    help = "Request ingestion or retraction of ONE contributed dataset."

    def add_arguments(self, parser):
        parser.add_argument("dataset_id", type=int)
        group = parser.add_mutually_exclusive_group()
        group.add_argument("--retract", action="store_true")
        group.add_argument("--status", action="store_true")

    def handle(self, *args, **options):
        pk = options["dataset_id"]
        if options["status"]:
            rec = DatasetIngestion.objects.filter(dataset_id=pk).first()
            if rec is None:
                self.stdout.write(f"dataset {pk}: no ingestion has been requested")
            else:
                self.stdout.write(f"dataset {pk}: {rec.action} {rec.status} job={rec.job_id or '-'} "
                                  f"{rec.detail} {rec.stages}")
            return
        if not ingest.enabled():
            raise CommandError("DATASET_AUTO_INGEST is off")
        wanted_in = ingest.is_ingestable(ingest.rule_row(pk))
        if options["retract"]:
            if wanted_in:
                raise CommandError(f"dataset {pk} still qualifies; make it private first")
            ingest.remove_registry_row(pk)
            ingest.request(pk, ingest.RETRACT)
        else:
            if not wanted_in:
                raise CommandError(f"dataset {pk} does not qualify for ingestion")
            from api.dataset_access import is_dataset_embargoed
            if is_dataset_embargoed(pk):
                raise CommandError(f"dataset {pk} is embargoed")
            ingest.request(pk, ingest.INDEX)
        self.stdout.write(f"dataset {pk}: requested")
