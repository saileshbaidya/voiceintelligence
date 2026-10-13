import json
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from azure.core.exceptions import ResourceExistsError, ResourceModifiedError, ServiceRequestError, HttpResponseError

import audio_processing as pipeline


class AudioTests(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict("os.environ", {
            "AUDIO_INPUT_CONTAINER": "voicerecordings",
            "AUDIO_RESULTS_CONTAINER": "audio-results",
            "AZURE_OPENAI_TRANSCRIPTION_DEPLOYMENT": "speech",
            "AZURE_OPENAI_CLASSIFICATION_DEPLOYMENT": "chat",
        }, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.data = {"url": "https://example.blob.core.windows.net/voicerecordings/message.wav", "eTag": "rev1"}
        self.storage = MagicMock()
        self.storage.__enter__.return_value = self.storage
        self.storage.url = "https://example.blob.core.windows.net/"
        self.source, self.output, self.lock = MagicMock(), MagicMock(), MagicMock()
        self.source.get_blob_properties.return_value = SimpleNamespace(etag='"rev1"', size=10)
        self.source.download_blob.return_value.readall.return_value = b"audio"
        self.output.exists.return_value = False
        self.storage.get_blob_client.side_effect = lambda container, name: (
            self.source if container == "voicerecordings" else
            self.lock if name.startswith("claims/") else self.output
        )
        self.client = MagicMock()
        self.client.__enter__.return_value = self.client
        self.client.audio.transcriptions.create.return_value = SimpleNamespace(text="Doctor appointment tomorrow.")
        self.set_response("doctor_appointment_reminder")
        storage_patch = patch.object(pipeline, "storage_client", return_value=self.storage)
        client_patch = patch.object(pipeline, "openai_client", return_value=self.client)
        self.mock_storage = storage_patch.start()
        self.mock_client = client_patch.start()
        self.addCleanup(storage_patch.stop)
        self.addCleanup(client_patch.stop)

    def set_response(self, category, finish="stop"):
        self.client.chat.completions.create.return_value = SimpleNamespace(choices=[
            SimpleNamespace(finish_reason=finish, message=SimpleNamespace(
                content=json.dumps({"category": category, "reason": "Message content indicates this category."})
            ))
        ])

    def result(self):
        return json.loads(self.output.upload_blob.call_args.args[0])

    def test_pipeline_stores_transcript_and_reminder(self):
        pipeline.process_blob(self.data, "event1")
        self.assertEqual(self.result()["classification"]["category"], "doctor_appointment_reminder")
        self.assertEqual(self.result()["transcript"], "Doctor appointment tomorrow.")
        self.assertEqual(self.client.audio.transcriptions.create.call_args.kwargs["model"], "speech")
        self.assertFalse(self.output.upload_blob.call_args.kwargs["overwrite"])

    @patch("retries.time.sleep")
    def test_upload_retry_reuses_classification(self, sleep):
        self.output.upload_blob.side_effect = [ServiceRequestError("connection lost"), None]
        pipeline.process_blob(self.data, "event1")
        self.assertEqual(self.output.upload_blob.call_count, 2)
        self.client.audio.transcriptions.create.assert_called_once()
        self.client.chat.completions.create.assert_called_once()
        self.assertEqual(self.output.upload_blob.call_args_list[0], self.output.upload_blob.call_args_list[1])

    @patch("retries.time.sleep")
    def test_upload_committed_before_connection_loss(self, sleep):
        self.output.upload_blob.side_effect = [ServiceRequestError("connection lost"), ResourceExistsError("exists")]
        pipeline.process_blob(self.data, "event1")
        self.assertEqual(self.output.upload_blob.call_count, 2)
        self.client.chat.completions.create.assert_called_once()

    def test_scam_response(self):
        self.set_response("scam")
        pipeline.process_blob(self.data, "event1")
        self.assertEqual(self.result()["classification"]["category"], "scam")

    def test_duplicate_avoids_ai(self):
        self.output.exists.return_value = True
        pipeline.process_blob(self.data, "event1")
        self.mock_client.assert_not_called()
        self.output.upload_blob.assert_not_called()

    def test_competing_delivery_does_not_call_ai(self):
        error = HttpResponseError(message="busy")
        error.status_code = 409
        error.error_code = "LeaseAlreadyPresent"
        self.lock.acquire_lease.side_effect = error
        with self.assertRaises(pipeline.ProcessingBusy):
            pipeline.process_blob(self.data, "duplicate")
        self.mock_client.assert_not_called()
        self.output.upload_blob.assert_not_called()

    def test_rechecks_result_after_acquiring_claim(self):
        self.output.exists.side_effect = [False, True]
        pipeline.process_blob(self.data, "duplicate")
        self.mock_client.assert_not_called()
        self.lock.acquire_lease.return_value.release.assert_called_once()

    def test_failure_releases_claim_for_next_delivery(self):
        self.client.audio.transcriptions.create.side_effect = RuntimeError("failed")
        with self.assertRaises(RuntimeError):
            pipeline.process_blob(self.data, "first")
        self.lock.acquire_lease.return_value.release.assert_called_once()
        self.client.audio.transcriptions.create.side_effect = None
        pipeline.process_blob(self.data, "retry")
        self.assertEqual(self.result()["status"], "completed")

    def test_lease_loss_after_transcription_stops_classification(self):
        from processing_claim import ProcessingClaimLost

        def transcribe(**kwargs):
            error = HttpResponseError(message="lease lost")
            error.status_code = 409
            self.lock.acquire_lease.return_value.renew.side_effect = error
            return SimpleNamespace(text="Doctor appointment tomorrow.")

        self.client.audio.transcriptions.create.side_effect = transcribe
        with self.assertRaises(ProcessingClaimLost):
            pipeline.process_blob(self.data, "first")
        self.client.chat.completions.create.assert_not_called()
        self.output.upload_blob.assert_not_called()

    @patch("processing_claim.time.sleep")
    def test_transient_lease_failure_after_transcription_preserves_progress(self, sleep):
        def transcribe(**kwargs):
            self.lock.acquire_lease.return_value.renew.side_effect = [
                ServiceRequestError("temporary"), None, None,
            ]
            return SimpleNamespace(text="Doctor appointment tomorrow.")

        self.client.audio.transcriptions.create.side_effect = transcribe
        pipeline.process_blob(self.data, "event1")
        self.assertEqual(self.result()["status"], "completed")
        self.client.audio.transcriptions.create.assert_called_once()
        self.client.chat.completions.create.assert_called_once()
        sleep.assert_called_once_with(1.0)

    def test_output_and_non_audio_are_ignored(self):
        for path in ["audio-results/result.json", "voicerecordings/message.txt", "other/message.wav"]:
            pipeline.process_blob({"url": "https://example.blob.core.windows.net/" + path}, "event1")
        self.mock_storage.assert_not_called()

    def test_superseded_event_is_ignored(self):
        self.data["eTag"] = "old"
        pipeline.process_blob(self.data, "event1")
        self.mock_client.assert_not_called()

    def test_replacement_during_download_is_ignored(self):
        self.source.download_blob.side_effect = ResourceModifiedError("changed")
        pipeline.process_blob(self.data, "event1")
        self.mock_client.assert_not_called()
        self.output.upload_blob.assert_not_called()

    def test_oversized_audio_is_recorded_without_ai(self):
        self.source.get_blob_properties.return_value.size = pipeline.MAX_AUDIO_BYTES + 1
        pipeline.process_blob(self.data, "event1")
        self.assertEqual(self.result()["status"], "skipped")
        self.source.download_blob.assert_not_called()
        self.mock_client.assert_not_called()

    def test_empty_transcript_is_unknown(self):
        self.client.audio.transcriptions.create.return_value.text = " "
        pipeline.process_blob(self.data, "event1")
        self.assertEqual(self.result()["classification"]["category"], "unknown")
        self.client.chat.completions.create.assert_not_called()

    def test_transcript_at_byte_limit_is_classified_with_output_limit(self):
        transcript = "a" * pipeline.MAX_TRANSCRIPT_BYTES
        result = pipeline.classify_transcript(self.client, "chat", transcript)
        self.assertEqual(result["category"], "doctor_appointment_reminder")
        request = self.client.chat.completions.create.call_args.kwargs
        self.assertEqual(request["max_tokens"], pipeline.MAX_CLASSIFICATION_TOKENS)
        self.assertEqual(json.loads(request["messages"][1]["content"])["transcript"], transcript)

    def test_long_transcripts_are_saved_as_skipped_without_chat_call(self):
        for transcript in ["a" * (pipeline.MAX_TRANSCRIPT_BYTES + 1),
                           "界" * (pipeline.MAX_TRANSCRIPT_BYTES // 3 + 1),
                           "\x00" * 3_000]:
            with self.subTest(transcript_bytes=len(transcript.encode("utf-8"))):
                self.client.audio.transcriptions.create.return_value.text = transcript
                pipeline.process_blob(self.data, "event1")
                result = self.result()
                self.assertEqual(result["status"], "skipped")
                self.assertEqual(result["transcript_bytes"], len(transcript.encode("utf-8")))
                self.assertNotIn("transcript", result)
                self.assertNotIn("classification", result)
                self.client.chat.completions.create.assert_not_called()

    def test_reason_length_limit(self):
        message = self.client.chat.completions.create.return_value.choices[0].message
        for length in [pipeline.MAX_REASON_CHARS, pipeline.MAX_REASON_CHARS + 1]:
            message.content = json.dumps({"category": "unknown", "reason": "a" * length})
            if length == pipeline.MAX_REASON_CHARS:
                self.assertEqual(len(pipeline.classify_transcript(self.client, "chat", "message")["reason"]), length)
            else:
                with self.assertRaises(pipeline.WorkflowError):
                    pipeline.classify_transcript(self.client, "chat", "message")

    def test_invalid_classification_and_truncation_propagate(self):
        for category, finish in [("legitimate", "stop"), ("scam", "length")]:
            self.set_response(category, finish)
            with self.assertRaises(ValueError):
                pipeline.classify_transcript(self.client, "chat", "message")

    def test_api_failure_propagates_without_result(self):
        self.client.audio.transcriptions.create.side_effect = RuntimeError("service unavailable")
        with self.assertRaises(RuntimeError):
            pipeline.process_blob(self.data, "event1")
        self.output.upload_blob.assert_not_called()

    def test_wrong_storage_account_is_rejected(self):
        self.data["url"] = "https://other.blob.core.windows.net/voicerecordings/message.wav"
        with self.assertRaises(ValueError):
            pipeline.process_blob(self.data, "event1")
        self.source.download_blob.assert_not_called()

    def test_progress_logs_do_not_include_transcript_or_sas(self):
        self.data["url"] += "?sig=SECRET_TOKEN"
        with self.assertLogs(level="INFO") as captured:
            pipeline.process_blob(self.data, "event1")
        logs = "\n".join(captured.output)
        for stage in ["blob_download", "transcription", "classification", "result_upload"]:
            self.assertIn("stage=" + stage, logs)
        self.assertIn("category=doctor_appointment_reminder", logs)
        self.assertIn("elapsed_ms=", logs)
        self.assertNotIn("Doctor appointment tomorrow.", logs)
        self.assertNotIn("SECRET_TOKEN", logs)

    def test_failure_logs_stage_without_exception_body(self):
        self.client.audio.transcriptions.create.side_effect = RuntimeError("SECRET_RESPONSE")
        with self.assertLogs(level="ERROR") as captured:
            with self.assertRaises(RuntimeError):
                pipeline.process_blob(self.data, "event1")
        logs = "\n".join(captured.output)
        self.assertIn("stage=transcription", logs)
        self.assertIn("error_type=RuntimeError", logs)
        self.assertNotIn("SECRET_RESPONSE", logs)

    def test_service_failure_logs_status_request_id_and_location(self):
        error = RuntimeError("SECRET_RESPONSE")
        error.status_code = 403
        error.response = SimpleNamespace(headers={"x-ms-request-id": "request-123", "authorization": "SECRET_KEY"})
        error.error_code = "AuthorizationPermissionMismatch"
        self.source.download_blob.side_effect = error
        with self.assertLogs(level="ERROR") as captured:
            with self.assertRaises(RuntimeError):
                pipeline.process_blob(self.data, "event1")
        logs = "\n".join(captured.output)
        for expected in ["stage=blob_download", "http_status=403", "service_request_id=request-123",
                         "error_code=AuthorizationPermissionMismatch", "managed identity", "audio_processing.py:"]:
            self.assertIn(expected, logs)
        self.assertNotIn("SECRET_RESPONSE", logs)
        self.assertNotIn("SECRET_KEY", logs)

    def test_missing_setting_logs_setting_name(self):
        with patch.dict("os.environ", {"AZURE_OPENAI_TRANSCRIPTION_DEPLOYMENT": ""}):
            with self.assertLogs(level="ERROR") as captured:
                with self.assertRaises(ValueError):
                    pipeline.process_blob(self.data, "event1")
        self.assertIn("Missing Function App setting: AZURE_OPENAI_TRANSCRIPTION_DEPLOYMENT", "\n".join(captured.output))

    def test_expected_blob_replacement_is_not_logged_as_error(self):
        self.source.download_blob.side_effect = ResourceModifiedError("changed")
        with self.assertLogs(level="INFO") as captured:
            pipeline.process_blob(self.data, "event1")
        self.assertFalse(any(record.levelno >= 40 for record in captured.records))


if __name__ == "__main__":
    unittest.main()
