"""Automatic per-dataset ingestion (``datasets.ingest``, ``datasets.tasks_ingest``).

Off by default; with it on, whichever condition becomes true last asks for one dataset,
a dataset that stops being public is retracted, and nothing short of every stage is
called done. Nothing leaves the process: Celery, requests and Zulip are mocked.

    manage.py test datasets.tests_auto_ingest --settings=whg.settings_localtest --noinput
"""
import json
from datetime import timedelta
from unittest import mock

import requests
from django.core.management import CommandError, call_command
from django.test import override_settings
from django.utils import timezone

from api.models import GazetteerRegistryEntry
from datasets import ingest, tasks, tasks_ingest
from datasets.models import Dataset, DatasetIngestion
from datasets.tests_lifecycle import LifecycleBase
from licensing.models import License

URL = "https://gateway.invalid/api/registry/reingest"
OK_STAGES = {"embeddings": "ok: 3", "tiles": "none: no renderable geometry", "registry": "ok"}


def resp(status, body=None):
    r = mock.Mock(status_code=status)
    r.json.return_value = body if body is not None else {}
    return r


class Base(LifecycleBase):
    def setUp(self):
        super().setUp()
        Dataset.objects.filter(pk=self.ds.pk).update(lifecycle_state=None, public=False,
                                                     core=False, authority=False,
                                                     ds_status="wd-complete")
        for target, name in ((tasks_ingest.drive_dataset_ingestion, "delay"),
                             (tasks_ingest.drive_dataset_ingestion, "apply_async"),
                             (tasks, "index_to_pub"), (tasks, "unindex_from_pub")):
            p = mock.patch.object(target, name)
            setattr(self, f"m_{name}", p.start())
            self.addCleanup(p.stop)
        for path in ("whgmail.messaging.WHGmail", "whgmail.messaging.zulip_notification",
                     "datasets.signals.doi"):
            p = mock.patch(path)
            m = p.start()
            self.addCleanup(p.stop)
            if path.endswith("zulip_notification"):
                self.zulip = m

    def save(self, **fields):
        ds = Dataset.objects.get(pk=self.ds.pk)
        for k, v in fields.items():
            setattr(ds, k, v)
        with self.captureOnCommitCallbacks(execute=True):
            ds.save()

    def rec(self, pk=None):
        return DatasetIngestion.objects.filter(dataset_id=pk or self.ds.pk).first()

    def row(self, **kw):
        return GazetteerRegistryEntry.objects.create(
            id=f"whg:{self.ds.pk}", name="x", namespace="whg", entry_class="dataset", **kw)

    def qualify(self):
        Dataset.objects.filter(pk=self.ds.pk).update(public=True, ds_status="indexed")


class RuleTests(Base):
    def test_public_and_not_core_whatever_authority_or_status_say(self):
        legacy = {"public": True, "core": False, "lifecycle_state": None}
        for extra in ({}, {"authority": False, "ds_status": "wd-complete"},
                      {"authority": False, "ds_status": "uploaded"}, {"core": None}):
            self.assertTrue(ingest.is_ingestable({**legacy, **extra}), extra)
        for change in ({"public": False}, {"core": True},
                       {"core": True, "authority": True}, {"lifecycle_state": "accepted"}):
            self.assertFalse(ingest.is_ingestable({**legacy, **change}), change)
        v4 = {"public": True, "core": False, "lifecycle_state": "published"}
        self.assertTrue(ingest.is_ingestable(v4))
        self.assertFalse(ingest.is_ingestable({**v4, "public": False}))
        self.assertFalse(ingest.is_ingestable(None))

    def test_the_queryset_filter_agrees_with_the_rule(self):
        for public in (True, False):
            for core in (True, False):
                for state in (None, "published", "accepted"):
                    Dataset.objects.filter(pk=self.ds.pk).update(
                        public=public, core=core, lifecycle_state=state)
                    listed = Dataset.objects.filter(ingest.eligible_q(), pk=self.ds.pk).exists()
                    self.assertEqual(listed, ingest.is_ingestable(ingest.rule_row(self.ds.pk)),
                                     (public, core, state))

    def test_redistribution_is_never_assumed(self):
        for spdx in ("CC-BY-4.0", "CC0-1.0", "ODbL-1.0", "custom-public-domain", "custom-ogl-yukon-2.0"):
            self.assertIs(ingest.redistributable(spdx), True, spdx)
        for spdx in (None, "", "custom-ukds-eul"):
            self.assertIsNone(ingest.redistributable(spdx), spdx)


@override_settings(DATASET_AUTO_INGEST=False)
class OffTests(Base):
    def test_off_records_queues_and_deletes_nothing(self):
        self.row()
        self.save(public=True)
        self.save(public=False)
        self.assertIsNone(self.rec())
        self.m_delay.assert_not_called()
        self.assertTrue(GazetteerRegistryEntry.objects.filter(id=f"whg:{self.ds.pk}").exists())
        self.assertEqual(tasks_ingest.sweep_dataset_ingestions.run(), {"status": "disabled"})
        with self.assertRaises(CommandError):
            call_command("ingest_dataset", str(self.ds.pk))

    def test_default_is_off(self):
        from whg import settings as base
        self.assertIs(base.DATASET_AUTO_INGEST, False)


@override_settings(DATASET_AUTO_INGEST=True)
class TriggerTests(Base):
    def test_becoming_public_triggers_whatever_authority_and_status_say(self):
        for status in ("uploaded", "reconciling", "wd-complete", "accessioning"):
            Dataset.objects.filter(pk=self.ds.pk).update(public=False, ds_status=status)
            DatasetIngestion.objects.all().delete()
            self.m_delay.reset_mock()
            self.save(public=True)
            self.assertEqual((self.rec().action, self.rec().status), ("index", "pending"), status)
            self.m_delay.assert_called_once_with(self.ds.pk)

    def test_ceasing_to_be_core_while_public_triggers(self):
        Dataset.objects.filter(pk=self.ds.pk).update(public=True, core=True)
        self.save(title="Renamed")
        self.assertIsNone(self.rec())
        self.save(core=False)
        self.assertEqual(self.rec().action, "index")

    def test_core_dataset_made_public_is_not_requested(self):
        Dataset.objects.filter(pk=self.ds.pk).update(core=True)
        self.save(public=True)
        self.assertIsNone(self.rec())

    def test_update_fields_save_triggers(self):
        ds = Dataset.objects.get(pk=self.ds.pk)
        ds.public = True
        with self.captureOnCommitCallbacks(execute=True):
            ds.save(update_fields=["public"])
        self.assertEqual(self.rec().action, "index")

    def test_saving_an_already_public_never_ingested_dataset_does_nothing(self):
        Dataset.objects.filter(pk=self.ds.pk).update(public=True, ds_status="reconciling")
        self.m_delay.reset_mock()
        self.save()
        self.save(title="Renamed")
        self.save(authority=True)
        self.save(ds_status="indexed")      # handle_status_change saves again from pre_save
        self.save(ds_status="accessioning")
        ds = Dataset.objects.get(pk=self.ds.pk)
        with self.captureOnCommitCallbacks(execute=True):
            ds.save(update_fields=["public"])
        self.assertIsNone(self.rec())
        self.m_delay.assert_not_called()
        self.assertEqual(tasks_ingest.sweep_dataset_ingestions.run(), {"checked": 0, "given_up": 0})

    def test_lifecycle_dataset_is_left_to_its_own_route(self):
        Dataset.objects.filter(pk=self.ds.pk).update(lifecycle_state="accepted")
        self.save(public=True, lifecycle_state="published")
        self.assertIsNone(self.rec())

    def test_embargoed_is_not_requested(self):
        self.row(status="embargoed")
        self.save(public=True)
        self.assertIsNone(self.rec())

    def test_made_private_retracts_and_removes_the_row(self):
        self.qualify()
        self.row()
        self.save(public=False)
        self.assertEqual((self.rec().action, self.rec().status), ("retract", "pending"))
        self.assertFalse(GazetteerRegistryEntry.objects.filter(id=f"whg:{self.ds.pk}").exists())

    def test_made_private_with_only_a_registry_row_retracts(self):
        Dataset.objects.filter(pk=self.ds.pk).update(public=True, core=True)  # not qualifying
        self.save(public=False)
        self.assertIsNone(self.rec())  # nothing could be anywhere
        Dataset.objects.filter(pk=self.ds.pk).update(public=True, core=True)
        self.row()
        self.save(public=False)
        self.assertEqual(self.rec().action, "retract")

    def test_losing_eligibility_while_public_retracts_nothing(self):
        # marked core while public: left in place, nothing is withdrawn
        self.qualify()
        self.row()
        self.save(core=True)
        self.assertIsNone(self.rec())
        self.assertTrue(GazetteerRegistryEntry.objects.filter(id=f"whg:{self.ds.pk}").exists())

    def test_embargoed_row_survives_retraction(self):
        self.qualify()
        self.row(status="embargoed")
        self.save(public=False)
        self.assertEqual(self.rec().action, "retract")
        self.assertTrue(GazetteerRegistryEntry.objects.filter(id=f"whg:{self.ds.pk}").exists())

    def test_delete_retracts_and_the_record_outlives_the_dataset(self):
        self.qualify()
        self.row()
        pk = self.ds.pk
        with self.captureOnCommitCallbacks(execute=True):
            Dataset.objects.get(pk=pk).delete()
        self.assertEqual(self.rec(pk).action, "retract")
        self.assertFalse(GazetteerRegistryEntry.objects.filter(id=f"whg:{pk}").exists())

    def test_command_takes_one_qualifying_dataset(self):
        with self.assertRaises(CommandError):
            call_command("ingest_dataset", str(self.ds.pk))
        self.qualify()
        with self.captureOnCommitCallbacks(execute=True):
            call_command("ingest_dataset", str(self.ds.pk), stdout=mock.Mock())
        self.assertEqual(self.rec().action, "index")
        with self.assertRaises(CommandError):
            call_command("ingest_dataset", str(self.ds.pk), "--retract")


@override_settings(DATASET_AUTO_INGEST=True, CRC_REINGEST_URL=URL)
class DriveTests(Base):
    def setUp(self):
        super().setUp()
        env = mock.patch.dict("os.environ", {"REINGEST_DATASET_TOKEN": "t"})
        env.start()
        self.addCleanup(env.stop)
        p, g = mock.patch.object(requests, "post"), mock.patch.object(requests, "get")
        self.post, self.get = p.start(), g.start()
        self.addCleanup(p.stop)
        self.addCleanup(g.stop)
        self.qualify()
        ingest.request(self.ds.pk, "index")

    def drive(self):
        return tasks_ingest.drive_dataset_ingestion.run(self.ds.pk)

    def start_job(self):
        jid = str(int((timezone.now() + timedelta(seconds=5)).timestamp() * 1000))
        self.post.return_value = resp(202, {"job_id": jid, "status": "queued"})
        self.drive()
        self.assertEqual(self.rec().job_id, jid)

    def finish(self, **body):
        self.get.return_value = resp(200, {"status": "completed", "indexed": True, **body})
        return self.drive()

    def test_done_only_when_every_stage_reports(self):
        self.start_job()
        self.assertEqual(self.post.call_args.kwargs["json"], {"namespace": f"whg:{self.ds.pk}"})
        self.assertEqual(self.finish(stages=OK_STAGES)["status"], "done")
        self.zulip.assert_not_called()

    def test_a_failed_or_disabled_stage_is_partial_and_announced(self):
        for stages in ({**OK_STAGES, "tiles": "blocked: tippecanoe not found"},
                       {**OK_STAGES, "embeddings": "disabled"}, None):
            ingest.request(self.ds.pk, "index")
            self.zulip.reset_mock()
            self.start_job()
            self.assertEqual(self.finish(**({"stages": stages} if stages else {}))["status"], "partial", stages)
            self.assertTrue(self.rec().detail)
            self.zulip.assert_called_once()

    def test_completed_but_not_indexed_fails(self):
        self.start_job()
        self.assertEqual(self.finish(indexed=False, stages=OK_STAGES)["status"], "failed")

    def test_failed_job(self):
        self.start_job()
        self.get.return_value = resp(200, {"status": "failed", "reason": "lock_conflict"})
        self.assertEqual(self.drive()["status"], "pending")  # retried
        self.assertEqual(self.rec().job_id, "")
        self.start_job()
        self.get.return_value = resp(200, {"status": "failed", "reason": "stage_error", "message": "m"})
        self.assertEqual(self.drive()["status"], "failed")
        self.assertIn("stage_error", self.rec().detail)

    def test_other_datasets_job_and_a_stale_job_are_not_adopted(self):
        for detail in ({"job_id": "9999999999999", "namespace": "whg:1"},
                       {"job_id": "1000000000000", "namespace": f"whg:{self.ds.pk}"}):
            self.post.return_value = resp(409, {"detail": detail})
            self.assertEqual(self.drive()["status"], "pending")
            self.assertEqual(self.rec().job_id, "", detail)

    def test_unreachable_stays_pending_then_the_sweep_gives_up_aloud(self):
        self.post.side_effect = requests.ConnectionError()
        self.assertEqual(self.drive()["status"], "pending")
        DatasetIngestion.objects.update(requested_at=timezone.now() - timedelta(hours=25))
        self.assertEqual(tasks_ingest.sweep_dataset_ingestions.run()["given_up"], 1)
        self.assertEqual(self.rec().status, "failed")
        self.zulip.assert_called_once()

    def test_unconfigured_fails_visibly(self):
        with override_settings(CRC_REINGEST_URL=""):
            self.assertEqual(self.drive()["status"], "failed")
        self.post.assert_not_called()

    def test_never_acts_against_the_current_state(self):
        Dataset.objects.filter(pk=self.ds.pk).update(public=False)
        self.assertEqual(self.drive()["status"], "failed")
        ingest.request(self.ds.pk, "retract")
        self.qualify()
        self.assertEqual(self.drive()["status"], "failed")
        self.post.assert_not_called()

    def test_retract(self):
        Dataset.objects.filter(pk=self.ds.pk).update(public=False)
        ingest.request(self.ds.pk, "retract")
        self.start_job()
        self.assertEqual(self.post.call_args.kwargs["json"],
                         {"namespace": f"whg:{self.ds.pk}", "action": "retract"})
        self.row()  # as if an index job already running had pushed it back
        self.assertEqual(self.finish(indexed=False, stages={"tiles": "ok: removed"})["status"], "done")
        self.assertFalse(GazetteerRegistryEntry.objects.filter(id=f"whg:{self.ds.pk}").exists())


class DiscoveryLicenceTests(Base):
    def entry(self):
        self.client.force_login(self.editor)
        r = self.client.get("/reconcile/authority-datasets")
        self.assertEqual(r.status_code, 200, r.content[:200])
        return {d["id"]: d for d in json.loads(r.content)["result"]}[self.ds.pk]

    @override_settings(DATASET_AUTO_INGEST=False)
    def test_the_licence_is_sent_with_automatic_ingestion_off(self):
        # A full rebuild reads this listing too: no licence must read as "withhold outlines".
        self.qualify()
        Dataset.objects.filter(pk=self.ds.pk).update(license=None)
        e = self.entry()
        self.assertIsNone(e["license_spdx"])
        self.assertIsNone(e["redistributable"])
        self.assertNotIn("license__spdx_id", e)

    @override_settings(DATASET_AUTO_INGEST=True)
    def test_licence_travels_with_the_listing(self):
        self.qualify()
        Dataset.objects.filter(pk=self.ds.pk).update(license=None)
        e = self.entry()
        self.assertEqual((e["license_spdx"], e["redistributable"]), (None, None))
        lic, _ = License.objects.get_or_create(spdx_id="CC-BY-4.0", defaults={"label": "CC BY 4.0"})
        Dataset.objects.filter(pk=self.ds.pk).update(license=lic)
        e = self.entry()
        self.assertEqual((e["license_spdx"], e["redistributable"]), ("CC-BY-4.0", True))
