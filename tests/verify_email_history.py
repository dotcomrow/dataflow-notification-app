"""Evaluate the archived email envelope with the NiFi runtime's expression engine."""
import json
import re
import subprocess
import sys
import tempfile
import textwrap
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "manifests/10-nifi-platform-notification-flow.yaml"

EVALUATOR = r'''
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.nifi.attribute.expression.language.Query;
import org.apache.nifi.attribute.expression.language.StandardEvaluationContext;

class EvaluateHistory {
    private static final String RESOLVED = "platform.email_history_delivered_to";

    static StandardEvaluationContext context(Map<String, String> attributes, String resolved) {
        var result = new HashMap<>(attributes);
        if (resolved != null) result.put(RESOLVED, resolved);
        return new StandardEvaluationContext(result);
    }

    public static void main(String[] args) throws Exception {
        var route = Query.prepare(Files.readString(Path.of(args[0])));
        var envelope = Query.prepare(Files.readString(Path.of(args[1])));
        var recipient = Query.prepare(Files.readString(Path.of(args[2])));
        var attributes = new HashMap<>(Map.of(
            "platform.delivery_channel", "email",
            "platform.executor_status", "sent",
            "platform.email_history_recipient", "archive@example.test",
            "platform.email_history_subject", "An email with \"quotes\" and\na newline",
            "platform.notification_request_id", "d780df30-f450-49f5-b592-eb3ecc6fc699",
            "platform.executor_provider_message_id", "fixture-message-id",
            "platform.event_key", "crm.external-signup.email-confirmation"
        ));
        for (var status : new String[]{"sent", "failed"}) {
            attributes.put("platform.executor_status", status);

            if (status.equals("sent")) {
                attributes.remove("platform.email_history_recipient");
                attributes.put("platform.executor_email_envelope_to", "delivered@example.test");
            } else {
                attributes.remove("platform.executor_email_envelope_to");
                attributes.put("platform.email_history_recipient", "archive@example.test");
            }
            var context = context(attributes, recipient.evaluateExpressions(context(attributes, null), null));
            System.out.println(route.evaluateExpressions(context, null));
            System.out.println(envelope.evaluateExpressions(context, null));
        }
        attributes.put("platform.executor_response_mode", "dry_run");
        System.out.println(route.evaluateExpressions(context(attributes, recipient.evaluateExpressions(context(attributes, null), null)), null));
        attributes.remove("platform.executor_response_mode");
        attributes.put("platform.delivery_channel", "browser_push");
        System.out.println(route.evaluateExpressions(context(attributes, recipient.evaluateExpressions(context(attributes, null), null)), null));
        attributes.put("platform.delivery_channel", "email");
        attributes.remove("platform.email_history_recipient");
        System.out.println(route.evaluateExpressions(context(attributes, recipient.evaluateExpressions(context(attributes, null), null)), null));
    }
}
'''


def main():
    if len(sys.argv) not in (2, 3):
        raise SystemExit(f"Usage: {sys.argv[0]} '<NiFi Java classpath>' [snapshot.yaml]")
    if len(sys.argv) == 3:
        snapshot = Path(sys.argv[2])
    else:
        version = re.search(r"^  flowVersion: (\d+)$", MANIFEST.read_text(), re.MULTILINE)
        assert version is not None, "The notification flow must pin a Registry version"
        snapshot = ROOT / f"manifests/09-nifi-platform-notification-flow-snapshot-v{version[1]}.yaml"
    _, contents = snapshot.read_text().split(".json: |-\n", 1)
    flow = json.loads(textwrap.dedent(contents))["flowContents"]
    processors = {processor["name"]: processor["properties"] for processor in flow["processors"]}
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        java_source = root / "EvaluateHistory.java"
        route = root / "route.el"
        envelope = root / "envelope.el"
        recipient = root / "recipient.el"
        java_source.write_text(EVALUATOR)
        route.write_text(processors["route-platform-email-history-result"]["email"])
        envelope.write_text(processors["build-platform-email-history-result"]["Replacement Value"])
        recipient_expression = processors["normalize-platform-notification-delivery-result"].get(
            "platform.email_history_delivered_to", "${platform.email_history_recipient}"
        )
        recipient.write_text(recipient_expression)
        output = subprocess.check_output(
            ["java", "-cp", sys.argv[1], str(java_source), str(route), str(envelope), str(recipient)], text=True
        ).splitlines()

    assert len(output) == 7, output
    for index, status in enumerate(("sent", "failed")):
        assert output[2 * index] == "true"
        event = json.loads(output[2 * index + 1])
        timestamp = event.pop("occurred_at")
        assert len(timestamp) == 24 and timestamp[10] == "T" and timestamp.endswith("Z"), timestamp
        assert datetime.fromisoformat(timestamp).utcoffset() == timedelta(0)
        assert event == {
            "schema_version": 1,
            "type": "platform.notification.email.result",
            "request_id": "d780df30-f450-49f5-b592-eb3ecc6fc699",
            "recipient": "delivered@example.test" if status == "sent" else "archive@example.test",
            "subject": 'An email with "quotes" and\na newline',
            "status": status,
            "provider_message_id": "fixture-message-id",
            "event_key": "crm.external-signup.email-confirmation",
            "template_key": "",
            "source": "",
            "release_channel": "",
        }
    assert output[4:] == ["false", "false", "false"], output[4:]
    print("NiFi produced valid email-history JSON for sent and failed emails and skipped non-delivery events.")


if __name__ == "__main__":
    main()
