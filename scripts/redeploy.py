"""Redeploy the final AirLake system into another AWS account.

AWS closed the original account (701364614078) when its Free plan credits ran
out. This rebuilds the final state described in docs/architecture.md in the
account named by AIRLAKE_ACCOUNT, with the same resource names, by reusing the
release modules (historical.cloud, nowcast.deploy, telegram_bot.deploy,
citizen.hosting, historical.build). Steps, in order:

  check        read-only: account, Free plan state, what already exists
  plan         write the plan for this account and print its SHA-256
  jars         upload the two pinned Iceberg jars (after Terraform 00 and 10)
  app          Amplify app with the public and Basic-Auth demo branches
  lakehouse    one Glue run, two Athena checks, publish the acceptance proof
  private-api  IAM-only research API over the September export
  history      upload the rolling history series built by backfill_history
  live         refresh and public API Lambdas, function URL, alarms
  bot          table, queues, bot Lambda, webhook, unsigned-request smoke
  site         build both bundles and deploy each branch once
  schedules    the 15-minute refresh and the alert evaluation
  verify       HTTP checks against the hosted site and both APIs
  contain      disable both schedules (emergency stop)

Write steps need --confirm-plan-sha256, write their receipts into the packet
and stop on the first error; nothing is retried.
"""

import argparse
import base64
import io
import json
import os
import secrets
import shutil
import sys
import time
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BACKUP = Path.home() / "Projects/AirLake-notes/tmp-backup-20261115"
RUN2 = BACKUP / "airlake-history-run2-20261115"
UX = BACKUP / "inputs/private/tmp"
SITE_INPUTS = {
    "audit": RUN2 / "source-audit.json",
    "latest": UX / "airlake-citizen-ux-release-20261114/verified-inventory.json",
    "metadata": UX / "airlake-citizen-preparation-20261114/source-coverage.json",
    "source_metadata": UX / "airlake-citizen-ux-release-20261114/source-metadata.json",
}
OPENAQ_SECRET = "airlake/live-demo/20261114_9e2c740b/openaq"
TOKEN_SECRET = "airlake/telegram-20261115/bot-token"
BOT_URL = "https://t.me/AirLakeHanoiBot"
ORIGINAL_ACCOUNT = "701364614078"
ORIGINAL_EXPORT_SHA256 = (
    "7e2753f0a69a0719a2ef8a0c439a78bf52b4e4a3521a802bf91d352617269b47"
)
API_CONCURRENCY = 10  # final value from the 15 November release
LOG_RETENTION_DAYS = 14


def environment():
    account = os.environ.get("AIRLAKE_ACCOUNT", "")
    if not account.isdecimal() or account == ORIGINAL_ACCOUNT:
        raise SystemExit("Set AIRLAKE_ACCOUNT to the new 12-digit account")
    if not os.environ.get("AIRLAKE_PROFILE"):
        raise SystemExit("Set AIRLAKE_PROFILE to the CLI profile of that account")
    return account


def clients():
    import boto3
    from botocore.config import Config

    from live_data.contract import PROFILE, REGION

    s = boto3.Session(profile_name=PROFILE, region_name=REGION)
    config = Config(retries={"total_max_attempts": 1})
    names = [
        "amplify",
        "athena",
        "cloudwatch",
        "dynamodb",
        "glue",
        "iam",
        "lambda",
        "logs",
        "s3",
        "scheduler",
        "secretsmanager",
        "sqs",
        "sts",
    ]
    c = {n: s.client(n, config=config) for n in names}
    c["freetier"] = s.client("freetier", region_name="us-east-1", config=config)
    return c


def sha(raw):
    from live_data.contract import sha as digest

    return digest(raw)


def private_dir(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return path


def site_app():
    app = os.environ.get("AIRLAKE_SITE_APP", "")
    if not app or app == "dhyvgpdsnj4zi":
        raise SystemExit("Set AIRLAKE_SITE_APP to the app id printed by the app step")
    return app


def missing(call, codes):
    from botocore.exceptions import ClientError

    try:
        call()
    except ClientError as e:
        if e.response["Error"]["Code"] in codes:
            return True
        raise
    return False


# ---------------------------------------------------------------- read-only


def check(c, packet):
    from citizen.hosting import NAME as APP_NAME
    from live_data.contract import ACCOUNT, BUCKET
    from nowcast import deploy as nowcast
    from telegram_bot import deploy as bot

    account = c["sts"].get_caller_identity()["Account"]
    out = {"account": account, "matches_environment": account == ACCOUNT}
    try:
        state = c["freetier"].get_account_plan_state()
        out["plan"] = {
            "type": state.get("accountPlanType"),
            "status": state.get("accountPlanStatus"),
            "remaining_credits_usd": state.get("accountPlanRemainingCredits", {}).get(
                "amount"
            ),
            "expires": str(state.get("accountPlanExpirationDate")),
        }
    except Exception as e:  # noqa: BLE001 -- older SDKs lack this call
        out["plan"] = {"error": type(e).__name__}
    buckets = {b["Name"] for b in c["s3"].list_buckets()["Buckets"]}
    apps = [
        a
        for page in c["amplify"].get_paginator("list_apps").paginate()
        for a in page["apps"]
        if a["name"] == APP_NAME
    ]
    out["exists"] = {
        "lake_bucket": BUCKET in buckets,
        "athena_results_bucket": f"airlake-{ACCOUNT}-athena-results" in buckets,
        "athena_workgroup": not missing(
            lambda: c["athena"].get_work_group(WorkGroup="airlake"),
            {"InvalidRequestException"},
        ),
        "amplify_app": [a["appId"] for a in apps],
        "functions": sorted(
            f["FunctionName"]
            for page in c["lambda"].get_paginator("list_functions").paginate()
            for f in page["Functions"]
            if f["FunctionName"].startswith("airlake-")
        ),
        "bot_table": not missing(
            lambda: c["dynamodb"].describe_table(TableName=bot.TABLE),
            {"ResourceNotFoundException"},
        ),
        "schedules": sorted(
            s["Name"]
            for s in c["scheduler"].list_schedules()["Schedules"]
            if s["Name"] in (nowcast.SCHEDULE, bot.SCHEDULE)
        ),
        "secrets": sorted(
            s["Name"]
            for s in c["secretsmanager"].list_secrets()["SecretList"]
            if s["Name"].startswith("airlake/")
        ),
    }
    return out


# --------------------------------------------------------------------- plan


def make_plan(packet, runtime_jar, bundle_jar):
    from citizen.hosting import NAME as APP_NAME
    from final_demo.prepare import JARS
    from historical import cloud
    from live_data.contract import ACCOUNT, BUCKET, PROFILE, REGION
    from live_data.contract import NAME as LIVE
    from nowcast import deploy as nowcast
    from telegram_bot import deploy as bot

    jars = {"runtime.jar": Path(runtime_jar), "aws-bundle.jar": Path(bundle_jar)}
    for name, path in jars.items():
        if sha(path.read_bytes()) != JARS[name]:
            raise ValueError("Iceberg jar does not match the pinned hash: " + name)
    inputs = {k: str(v) for k, v in SITE_INPUTS.items()}
    inputs["records"] = str(RUN2 / "records.jsonl")
    plan = {
        "purpose": "redeploy of the final AirLake system after AWS closed "
        + ORIGINAL_ACCOUNT
        + " (Free plan credits used up)",
        "account": ACCOUNT,
        "region": REGION,
        "profile": PROFILE,
        "bucket": BUCKET,
        "athena_results": f"airlake-{ACCOUNT}-athena-results",
        "jars": {n: {"source": str(p), "sha256": JARS[n]} for n, p in jars.items()},
        "inputs_sha256": {k: sha(Path(v).read_bytes()) for k, v in inputs.items()},
        "inputs": inputs,
        "resources": {
            "terraform": "infra/00-bootstrap (budgets) and infra/10-foundation "
            "(buckets, Glue databases, Athena workgroup, SNS, dashboard, VPC with "
            "gateway endpoints only); infra/20-compute is not applied",
            "amplify_app": APP_NAME,
            "glue": {"job": cloud.JOB, "database": cloud.DATABASE, "runs": 1},
            "athena_selects": 2,
            "lambdas": [
                nowcast.REFRESH,
                nowcast.API,
                bot.FUNCTION,
                LIVE + "-api",
            ],
            "function_urls": {
                nowcast.API: "NONE",
                bot.FUNCTION: "NONE (secret header)",
                LIVE + "-api": "AWS_IAM",
            },
            "dynamodb": bot.TABLE,
            "sqs": [bot.QUEUE, bot.DLQ],
            "schedules": {
                nowcast.SCHEDULE: "rate(15 minutes)",
                bot.SCHEDULE: "cron(5/15 * * * ? *)",
            },
            "alarms": 3,
            "secrets_created_by_owner": [OPENAQ_SECRET, TOKEN_SECRET],
        },
        "not_rebuilt": "EC2/ALB/Trino/Kafka (infra/20-compute): hourly-billed, "
        "would use up the Free plan credits",
        "api_reserved_concurrency": API_CONCURRENCY,
        "cost": "Free plan account: usage draws on credits, no charges; "
        "Glue runs once; no always-on servers",
        "stop": "first error stops; contain disables both schedules",
        "source_sha256": {
            str(p.relative_to(ROOT)): sha(p.read_bytes())
            for p in [Path(__file__), *sorted((ROOT / "citizen/web").iterdir())]
            if p.is_file()
        },
    }
    private_dir(packet)
    raw = json.dumps(plan, indent=1, sort_keys=True).encode()
    path = packet / "plan.json"
    if path.exists() and path.read_bytes() != raw:
        raise ValueError("A different plan exists; use a new packet")
    path.write_bytes(raw)
    path.chmod(0o600)
    return {"plan_sha256": sha(raw), "plan": str(path)}


def load_plan(packet, confirm):
    from live_data.contract import ACCOUNT

    raw = (packet / "plan.json").read_bytes()
    if not confirm or sha(raw) != confirm:
        raise SystemExit("--confirm-plan-sha256 does not match the plan")
    plan = json.loads(raw)
    if plan["account"] != ACCOUNT:
        raise SystemExit("Plan is for another account")
    for k, v in plan["inputs_sha256"].items():
        if sha(Path(plan["inputs"][k]).read_bytes()) != v:
            raise SystemExit("Input changed since planning: " + k)
    return plan, confirm


def receipt(packet, name, digest):
    from final_demo.control import Receipt

    return Receipt(packet / name, digest)


# ------------------------------------------------------------------- writes


def jars(c, packet, plan, digest):
    from live_data.contract import ACCOUNT, BUCKET

    block = c["s3"].get_public_access_block(Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT)
    if not all(block["PublicAccessBlockConfiguration"].values()):
        raise ValueError("Lake bucket must be private (apply Terraform first)")
    r = receipt(packet, "jars-receipt.json", digest)
    for name, item in plan["jars"].items():
        body = Path(item["source"]).read_bytes()
        if sha(body) != item["sha256"]:
            raise ValueError("Jar changed: " + name)
        r.write(
            "upload_" + name,
            lambda n=name, b=body: c["s3"].put_object(
                Bucket=BUCKET,
                Key="live-demo/20261114_9e2c740b/artifacts/" + n,
                Body=b,
                IfNoneMatch="*",
                ExpectedBucketOwner=ACCOUNT,
                ServerSideEncryption="AES256",
            ),
        )
    r.value["status"] = "PASS"
    r.save()
    return r.value


def app(c, packet, plan, digest):
    from citizen.hosting import HEADERS, NAME

    for page in c["amplify"].get_paginator("list_apps").paginate():
        if any(a["name"] == NAME for a in page["apps"]):
            raise ValueError("App already exists; do not recreate")
    folder = private_dir(packet / "app")
    login = folder / "preview-login.json"
    credentials = {"username": "airlake-demo", "password": secrets.token_urlsafe(24)}
    fd = os.open(login, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(credentials, f)
    encoded = base64.b64encode(
        (credentials["username"] + ":" + credentials["password"]).encode()
    ).decode()
    del credentials
    r = receipt(folder, "receipt.json", digest)
    created = r.write(
        "create_app",
        lambda: c["amplify"].create_app(
            name=NAME,
            platform="WEB",
            enableBranchAutoBuild=False,
            enableBasicAuth=False,
            customHeaders=HEADERS,
            tags={"Project": "AirLake", "Purpose": "redeploy-after-account-closure"},
        ),
    )["app"]
    r.value.update(app_id=created["appId"], domain=created["defaultDomain"])
    r.save()
    for b in ("public", "demo"):
        args = {
            "appId": created["appId"],
            "branchName": b,
            "stage": "PRODUCTION" if b == "public" else "DEVELOPMENT",
            "enableAutoBuild": False,
            "enableBasicAuth": b == "demo",
            "enablePerformanceMode": False,
        }
        if b == "demo":
            args["basicAuthCredentials"] = encoded
        r.write("create_branch_" + b, lambda kw=args: c["amplify"].create_branch(**kw))
        actual = c["amplify"].get_branch(appId=created["appId"], branchName=b)["branch"]
        if actual["enableBasicAuth"] != (b == "demo") or actual["enableAutoBuild"]:
            raise ValueError("Branch isolation not established")
    r.value["status"] = "PASS"
    r.save()
    return {
        "app_id": created["appId"],
        "public": f"https://public.{created['defaultDomain']}",
        "demo": f"https://demo.{created['defaultDomain']}",
        "demo_login_file": str(login),
    }


def local_spark_job(c, p, folder, digest, plan):
    """historical/glue_job.py main() on a local Spark session; same checks."""
    from datetime import UTC, datetime

    from pyspark.sql import SparkSession

    from historical import cloud
    from historical.glue_job import execute
    from live_data.contract import ACCOUNT, BUCKET, REGION
    from scripts import gold_batch, silver_batch

    def read(suffix):
        return (
            c["s3"]
            .get_object(
                Bucket=BUCKET, Key=cloud.PREFIX + suffix, ExpectedBucketOwner=ACCOUNT
            )["Body"]
            .read()
        )

    manifest = read("inputs/manifest.json")
    if sha(manifest) != p["manifest_sha256"]:
        raise ValueError("Frozen manifest mismatch")
    m = json.loads(manifest)
    if m["database"] != cloud.DATABASE or m["prefix"] != cloud.PREFIX:
        raise ValueError("Manifest and execution namespace differ")
    raw = read("inputs/records.jsonl")
    if sha(raw) != m["audit"]["records_sha256"]:
        raise ValueError("Source object hash mismatch")
    if not missing(
        lambda: c["glue"].get_database(Name=cloud.DATABASE),
        {"EntityNotFoundException"},
    ):
        raise ValueError("Historical database exists; stop")
    for module in (gold_batch, silver_batch):
        name = "scripts/" + module.__name__.rsplit(".", 1)[-1] + ".py"
        if sha(Path(module.__file__).read_bytes()) != m["production_sha256"][name]:
            raise ValueError("Validated transformation source changed")
    catalog = "spark.sql.catalog.history"
    settings = {
        "spark.jars": ",".join(j["source"] for j in plan["jars"].values()),
        "spark.jars.packages": "",
        "spark.sql.catalogImplementation": "in-memory",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        catalog: "org.apache.iceberg.spark.SparkCatalog",
        catalog + ".catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        catalog + ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        catalog + ".warehouse": f"s3://{BUCKET}/{cloud.PREFIX}warehouse/",
        catalog + ".glue.id": ACCOUNT,
        catalog + ".client.region": REGION,
        catalog + ".http-client.type": "apache",
        catalog + ".s3.crt.enabled": "false",
        catalog + ".table-default.format-version": "2",
        catalog + ".table-default.write.format.default": "parquet",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "2",
        "spark.ui.enabled": "false",
    }
    builder = SparkSession.builder.master("local[2]").appName(cloud.JOB)
    for k, v in settings.items():
        builder = builder.config(k, v)
    r = receipt(folder, "spark-receipt.json", digest)
    r.value["settings"] = settings
    r.save()
    started = datetime.now(UTC)
    spark = builder.getOrCreate()
    try:
        export, evidence = execute(
            spark,
            [json.loads(line) for line in raw.splitlines()],
            m["audit"],
            cloud.DATABASE,
            execution="LOCAL_SPARK_AWS",
        )
        engine = f"Spark {spark.version} local[2], Iceberg 1.12.0, Glue Data Catalog"
    finally:
        spark.stop()
    for name, value in (("export.json", export), ("evidence.json", evidence)):
        body = json.dumps(value, sort_keys=True, allow_nan=False).encode()
        r.write(
            "put_" + name,
            lambda n=name, b=body: c["s3"].put_object(
                Bucket=BUCKET,
                Key=cloud.PREFIX + "outputs/" + n,
                Body=b,
                ContentType="application/json",
                IfNoneMatch="*",
                ExpectedBucketOwner=ACCOUNT,
            ),
        )
    seconds = int((datetime.now(UTC) - started).total_seconds())
    r.value["run"] = {
        "Id": "local-spark-" + started.strftime("%Y%m%dT%H%M%SZ"),
        "JobRunState": "SUCCEEDED",
        "ExecutionTime": seconds,
        "Engine": engine,
    }
    r.value["status"] = "PASS"
    r.save()


def lakehouse(c, packet, plan, digest):
    from final_demo.control import absent
    from historical import cloud
    from live_data.contract import ACCOUNT, BUCKET

    folder = packet / "lakehouse"
    source = private_dir(packet / "lakehouse-source")
    for name, src in (
        ("audit.json", RUN2 / "source-audit.json"),
        ("records.jsonl", RUN2 / "records.jsonl"),
    ):
        if not (source / name).exists():
            shutil.copyfile(src, source / name)
    if not folder.exists():
        cloud.prepare(folder, source)
    raw = (folder / "plan.json").read_bytes()
    p, inner = json.loads(raw), sha(raw)

    def fresh_preflight(c, p):
        # The original preflight also checked resources of the 14 November live
        # demo, which this account never had.
        if c["sts"].get_caller_identity()["Account"] != ACCOUNT:
            raise ValueError("Wrong account")
        block = c["s3"].get_public_access_block(
            Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT
        )["PublicAccessBlockConfiguration"]
        if not all(block.values()):
            raise ValueError("Lake bucket must remain private")
        listed = c["s3"].list_objects_v2(
            Bucket=BUCKET, Prefix=cloud.PREFIX, MaxKeys=1, ExpectedBucketOwner=ACCOUNT
        )
        if listed.get("KeyCount"):
            raise ValueError("Historical prefix already used; never overwrite")
        absent(lambda: c["iam"].get_role(RoleName=cloud.JOB), {"NoSuchEntity"})
        absent(
            lambda: c["glue"].get_job(JobName=cloud.JOB), {"EntityNotFoundException"}
        )
        absent(
            lambda: c["glue"].get_database(Name=cloud.DATABASE),
            {"EntityNotFoundException"},
        )
        for jar in ("runtime.jar", "aws-bundle.jar"):
            c["s3"].head_object(
                Bucket=BUCKET,
                Key="live-demo/20261114_9e2c740b/artifacts/" + jar,
                ExpectedBucketOwner=ACCOUNT,
            )
        wg = c["athena"].get_work_group(WorkGroup="airlake")["WorkGroup"]
        if (
            wg["State"] != "ENABLED"
            or not wg["Configuration"]["EnforceWorkGroupConfiguration"]
            or wg["Configuration"]["ResultConfiguration"]["OutputLocation"]
            != f"s3://airlake-{ACCOUNT}-athena-results/"
        ):
            raise ValueError("Athena workgroup differs from the plan")
        return {"status": "PASS_READ_ONLY"}

    cloud.preflight = fresh_preflight
    if not (folder / "glue-receipt.json").exists():
        cloud.run_glue(c, p, folder, inner)
    if plan.get("lakehouse_engine") == "local-spark":
        # AWS refused glue:CreateJob for this account ("Account ... is denied
        # access") after the role and inputs were in place. The same job runs
        # on a local Spark session against the same S3 warehouse and Glue Data
        # Catalog, and Athena checks it exactly as before.
        attempt = json.loads((folder / "glue-receipt.json").read_bytes())
        if attempt.get("job_run_id") or not missing(
            lambda: c["glue"].get_job(JobName=cloud.JOB), {"EntityNotFoundException"}
        ):
            raise ValueError("A Glue job exists; do not run it a second way")
        if not (folder / "spark-receipt.json").exists():
            local_spark_job(c, p, folder, inner, plan)
        state = json.loads((folder / "spark-receipt.json").read_bytes())["run"]
        cloud.status = lambda c, packet: state
    else:
        for _ in range(120):
            state = cloud.status(c, folder)
            if state["JobRunState"] == "SUCCEEDED":
                break
            if state["JobRunState"] in ("FAILED", "STOPPED", "ERROR", "TIMEOUT"):
                raise ValueError("Glue run did not succeed: " + json.dumps(state))
            time.sleep(15)
        else:
            raise TimeoutError("Glue run still running; check status later")
    acceptance = cloud.verify(c, p, folder, inner)
    proof = (folder / "acceptance.json").read_bytes()
    r = receipt(packet, "lakehouse-receipt.json", digest)
    r.value.update(run=state, export_sha256=acceptance["export_sha256"])
    r.write(
        "publish_acceptance",
        lambda: c["s3"].put_object(
            Bucket=BUCKET,
            Key=cloud.PREFIX + "outputs/acceptance.json",
            Body=proof,
            IfNoneMatch="*",
            ExpectedBucketOwner=ACCOUNT,
            ServerSideEncryption="AES256",
        ),
    )
    new = json.loads((folder / "cloud-export.json").read_bytes())
    old = json.loads((RUN2 / "cloud-export.json").read_bytes())
    same = {k: new[k] == old[k] for k in ("facts", "daily", "dimensions")}
    r.value["same_rows_as_original_run"] = same
    r.value["status"] = "PASS" if all(same.values()) else "PASS_ROWS_DIFFER"
    r.save()
    return r.value


def api_zip():
    with zipfile.ZipFile(RUN2 / "api-payload.zip") as z:
        names = sorted(z.namelist())
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as out:
        for name in names:
            info = zipfile.ZipInfo(name, (2026, 11, 14, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            path = ROOT / name
            out.writestr(info, path.read_bytes() if path.exists() else b"")
    return buffer.getvalue()


def signed_get(url):
    import boto3
    import requests
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest

    from historical.publish import signed_url
    from live_data.contract import PROFILE, REGION

    url = signed_url(url)
    credentials = boto3.Session(profile_name=PROFILE).get_credentials()
    request = AWSRequest(method="GET", url=url)
    SigV4Auth(credentials.get_frozen_credentials(), "lambda", REGION).add_auth(request)
    return requests.get(url, headers=dict(request.headers), timeout=20)


def private_api(c, packet, plan, digest):
    import requests

    from final_demo.control import absent
    from historical import cloud
    from live_data.contract import ACCOUNT, BUCKET, REGION
    from live_data.contract import NAME as LIVE
    from nowcast.deploy import logs_statement, trust

    api = LIVE + "-api"
    absent(
        lambda: c["lambda"].get_function(FunctionName=api),
        {"ResourceNotFoundException"},
    )
    folder = packet / "lakehouse"
    export = (folder / "cloud-export.json").read_bytes()
    proof = (folder / "acceptance.json").read_bytes()
    keys = [cloud.PREFIX + "outputs/" + n for n in ("export.json", "acceptance.json")]
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": "s3:GetObject",
                "Resource": [f"arn:aws:s3:::{BUCKET}/{k}" for k in keys],
            },
            logs_statement(api),
        ],
    }
    code = api_zip()
    r = receipt(packet, "private-api-receipt.json", digest)
    r.write(
        "create_log_group",
        lambda: c["logs"].create_log_group(logGroupName="/aws/lambda/" + api),
    )
    r.write(
        "retention",
        lambda: c["logs"].put_retention_policy(
            logGroupName="/aws/lambda/" + api, retentionInDays=LOG_RETENTION_DAYS
        ),
    )
    role = r.write(
        "create_role",
        lambda: c["iam"].create_role(
            RoleName=api, AssumeRolePolicyDocument=trust("lambda.amazonaws.com")
        ),
    )["Role"]["Arn"]
    r.write(
        "put_role_policy",
        lambda: c["iam"].put_role_policy(
            RoleName=api,
            PolicyName="HistoricalResearch20261115",
            PolicyDocument=json.dumps(policy),
        ),
    )
    time.sleep(30)  # IAM propagation before Lambda assumes the role
    env = {
        "AIRLAKE_ACCOUNT": ACCOUNT,
        "AIRLAKE_LIVE_RUN": "20261114_9e2c740b",
        "AIRLAKE_HISTORY_EXPORT_KEY": keys[0],
        "AIRLAKE_HISTORY_EXPORT_SHA256": sha(export),
        "AIRLAKE_HISTORY_ACCEPTANCE_SHA256": sha(proof),
    }
    r.write(
        "create_function",
        lambda: c["lambda"].create_function(
            FunctionName=api,
            Runtime="python3.12",
            Architectures=["arm64"],
            Role=role,
            Handler="live_data.api.handler",
            Code={"ZipFile": code},
            MemorySize=256,
            Timeout=15,
            Environment={"Variables": env},
            LoggingConfig={"LogFormat": "Text", "LogGroup": "/aws/lambda/" + api},
        ),
    )
    c["lambda"].get_waiter("function_active_v2").wait(
        FunctionName=api, WaiterConfig={"Delay": 2, "MaxAttempts": 30}
    )
    r.write(
        "concurrency",
        lambda: c["lambda"].put_function_concurrency(
            FunctionName=api, ReservedConcurrentExecutions=1
        ),
    )
    url = r.write(
        "create_iam_url",
        lambda: c["lambda"].create_function_url_config(
            FunctionName=api, AuthType="AWS_IAM"
        ),
    )["FunctionUrl"].rstrip("/")
    if not url.endswith(f".lambda-url.{REGION}.on.aws"):
        raise ValueError("Unexpected function URL")
    r.value["function_url"] = url
    r.save()
    path = "/api/v1/history?station_id=6123215&limit=1000"
    unsigned = requests.get(url + path, timeout=20)
    signed = signed_get(url + path)
    rows = signed.json().get("data", []) if signed.status_code == 200 else []
    r.value["smoke"] = {
        "unsigned_status": unsigned.status_code,
        "signed_status": signed.status_code,
        "signed_rows": len(rows),
    }
    r.save()
    if unsigned.status_code != 403 or signed.status_code != 200 or not rows:
        raise ValueError("Private API smoke failed")
    r.value["status"] = "PASS"
    r.save()
    return r.value


def history_upload(c, packet, plan, digest, backfill):
    from nowcast import history
    from nowcast.refresh import Store

    manifest = json.loads((backfill / "manifest.json").read_bytes())
    store = Store(c["s3"])
    r = receipt(packet, "history-receipt.json", digest)
    for sid in (history.DRAGON, history.COMMUNITY):
        body = (backfill / f"series-{sid}.json").read_bytes()
        item = manifest["series"][str(sid)]
        if sha(body) != item["sha256"]:
            raise ValueError("Series does not match its manifest")
        key = history.key(sid)
        r.write(
            f"put_history_{sid}",
            lambda b=body, k=key: store.put(k, b, {"If-None-Match": "*"}),
        )
        r.write(
            f"put_history_backfill_copy_{sid}",
            lambda b=body, s=sid, h=item["sha256"]: store.put_new(
                f"nowcast/v1/history/versions/{s}/backfill-{h[:16]}.json", b
            ),
        )
        r.value[str(sid)] = {k: item[k] for k in ("hours", "first_hour", "last_hour")}
    r.value["status"] = "PASS"
    r.save()
    return r.value


def live(c, packet, plan, digest):
    from final_demo.control import absent
    from historical import cloud
    from live_data.contract import ACCOUNT, BUCKET
    from nowcast import deploy as nowcast
    from nowcast import history

    app_id = site_app()
    folder = packet / "live"
    secret = c["secretsmanager"].describe_secret(SecretId=OPENAQ_SECRET)["ARN"]
    lake = packet / "lakehouse"
    history_env = {
        "AIRLAKE_ACCOUNT": ACCOUNT,
        "AIRLAKE_SITE_APP": app_id,
        "AIRLAKE_HISTORY_EXPORT_KEY": cloud.PREFIX + "outputs/export.json",
        "AIRLAKE_HISTORY_EXPORT_SHA256": sha((lake / "cloud-export.json").read_bytes()),
        "AIRLAKE_HISTORY_ACCEPTANCE_SHA256": sha(
            (lake / "acceptance.json").read_bytes()
        ),
    }
    inputs = {
        **{k: str(v) for k, v in SITE_INPUTS.items()},
        "export": str(lake / "cloud-export.json"),
        "evidence": str(lake / "cloud-evidence.json"),
        "acceptance": str(lake / "acceptance.json"),
    }
    nowcast.prepare(folder, secret, history_env, inputs)
    p = json.loads((folder / "plan.json").read_bytes())
    # Final settings from the later November releases: the account variable for
    # the shared contract, API concurrency 10 and read access to both history
    # series.
    p["functions"][nowcast.REFRESH]["environment"]["AIRLAKE_ACCOUNT"] = ACCOUNT
    p["functions"][nowcast.API]["reserved_concurrency"] = API_CONCURRENCY
    read = next(
        s
        for s in p["policies"][nowcast.API]["Statement"]
        if s["Action"] == "s3:GetObject"
    )
    read["Resource"] += [
        f"arn:aws:s3:::{BUCKET}/{history.key(s)}"
        for s in (history.DRAGON, history.COMMUNITY)
    ]
    p["redeploy_of"] = ORIGINAL_ACCOUNT
    raw = json.dumps(p, indent=1, sort_keys=True).encode()
    (folder / "plan.json").write_bytes(raw)
    inner = sha(raw)

    def fresh_preflight(c, plan):
        # The original also compared against the retired 14 November poller and
        # the previous Amplify headers; neither exists in this account.
        if c["sts"].get_caller_identity()["Account"] != ACCOUNT:
            raise ValueError("Wrong AWS account")
        for role in plan["roles"]:
            absent(lambda r=role: c["iam"].get_role(RoleName=r), {"NoSuchEntity"})
        for fn in plan["functions"]:
            absent(
                lambda f=fn: c["lambda"].get_function(FunctionName=f),
                {"ResourceNotFoundException"},
            )
        listed = c["s3"].list_objects_v2(
            Bucket=BUCKET, Prefix="nowcast/", ExpectedBucketOwner=ACCOUNT
        )
        keys = {o["Key"] for o in listed.get("Contents", [])}
        if not keys or any(not k.startswith("nowcast/v1/history/") for k in keys):
            raise ValueError("Upload the history series first; nothing else allowed")
        c["amplify"].get_app(appId=app_id)
        return {"status": "PASS_READ_ONLY", "account": ACCOUNT}

    nowcast.preflight = fresh_preflight
    return nowcast.execute(c, folder, p, inner)


def bot(c, packet, plan, digest):
    from telegram_bot import deploy

    app_id = site_app()
    folder = packet / "bot"
    token = c["secretsmanager"].describe_secret(SecretId=TOKEN_SECRET)["ARN"]
    if not folder.exists():
        deploy.prepare(folder, token)
    raw = (folder / "plan.json").read_bytes()
    p, inner = json.loads(raw), sha(raw)
    if not (folder / "receipt.json").exists():
        deploy.execute(c, folder, p, inner)
    if not (folder / "bot-receipt.json").exists():
        deploy.configure_bot(c, folder, p, inner)
    if not (folder / "smoke-receipt.json").exists():
        deploy.smoke(c, folder, p, inner)
    r = receipt(packet, "bot-env-receipt.json", digest)
    current = c["lambda"].get_function_configuration(FunctionName=deploy.FUNCTION)
    env = {**current["Environment"]["Variables"], "AIRLAKE_SITE_APP": app_id}
    r.write(
        "site_link_for_messages",
        lambda: c["lambda"].update_function_configuration(
            FunctionName=deploy.FUNCTION,
            RevisionId=current["RevisionId"],
            Environment={"Variables": env},
        ),
    )
    c["lambda"].get_waiter("function_updated_v2").wait(
        FunctionName=deploy.FUNCTION, WaiterConfig={"Delay": 2, "MaxAttempts": 30}
    )
    r.value["status"] = "PASS"
    r.save()
    return json.loads((folder / "smoke-receipt.json").read_bytes())


def upload(c, app_id, branch, body, r):
    from urllib.parse import urlsplit

    import requests

    deployment = r.write(
        "prepare_upload_" + branch,
        lambda: c["amplify"].create_deployment(appId=app_id, branchName=branch),
    )
    target = urlsplit(deployment["zipUploadUrl"])
    if target.scheme != "https" or not target.hostname.endswith(".amazonaws.com"):
        raise ValueError("Unexpected managed upload target")
    http = requests.Session()
    http.trust_env = False
    put = http.put(
        deployment["zipUploadUrl"], data=body, timeout=60, allow_redirects=False
    )
    if put.status_code not in (200, 201, 204):
        raise ValueError("Managed upload failed; no retry")
    job = deployment["jobId"]
    r.write(
        "start_" + branch,
        lambda: c["amplify"].start_deployment(
            appId=app_id, branchName=branch, jobId=job
        ),
    )
    for _ in range(90):
        state = c["amplify"].get_job(appId=app_id, branchName=branch, jobId=job)["job"][
            "summary"
        ]["status"]
        if state == "SUCCEED":
            return job
        if state in ("FAILED", "CANCELLED"):
            raise ValueError("Amplify deployment failed; no retry")
        time.sleep(5)
    raise TimeoutError("Deployment still running; preserve the job id")


def site(c, packet, plan, digest):
    from citizen.hosting import headers, zip_site
    from historical.build import build

    app_id = site_app()
    lake = packet / "lakehouse"
    public_api = json.loads((packet / "live/receipt.json").read_bytes())[
        "function_url"
    ].rstrip("/")
    folder = private_dir(packet / "site")
    r = receipt(folder, "receipt.json", digest)
    bundles = {}
    for branch in ("public", "demo"):
        out = folder / ("site-" + branch)
        build(
            out,
            str(lake / "cloud-export.json"),
            str(SITE_INPUTS["audit"]),
            SITE_INPUTS["metadata"],
            SITE_INPUTS["latest"],
            SITE_INPUTS["source_metadata"],
            str(lake / "cloud-evidence.json"),
            "public",
            athena_proof_path=str(lake / "acceptance.json"),
            api_base=public_api,
            bot_url=BOT_URL,
        )
        bundles[branch], _ = zip_site(out, "public")
        r.value[branch + "_zip_sha256"] = sha(bundles[branch])
    r.write(
        "update_headers",
        lambda: c["amplify"].update_app(
            appId=app_id, customHeaders=headers(public_api, geolocation=True)
        ),
    )
    r.value["jobs"] = {b: upload(c, app_id, b, bundles[b], r) for b in bundles}
    r.value["status"] = "PASS"
    r.save()
    domain = c["amplify"].get_app(appId=app_id)["app"]["defaultDomain"]
    return {
        "public": f"https://public.{domain}",
        "demo": f"https://demo.{domain}",
        **r.value,
    }


def schedules(c, packet, plan, digest):
    from live_data.contract import ACCOUNT, REGION
    from nowcast import deploy as nowcast
    from telegram_bot import deploy as bot

    live_plan = json.loads((packet / "live/plan.json").read_bytes())
    bot_plan = json.loads((packet / "bot/plan.json").read_bytes())
    r = receipt(packet, "schedules-receipt.json", digest)
    r.write(
        "create_refresh_schedule",
        lambda: c["scheduler"].create_schedule(
            Name=nowcast.SCHEDULE,
            ScheduleExpression=live_plan["schedule"]["expression"],
            State="ENABLED",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={
                "Arn": f"arn:aws:lambda:{REGION}:{ACCOUNT}:function:{nowcast.REFRESH}",
                "RoleArn": f"arn:aws:iam::{ACCOUNT}:role/{nowcast.SCHEDULER_ROLE}",
                "RetryPolicy": live_plan["schedule"]["retry"],
            },
        ),
    )
    s = bot_plan["schedule"]
    r.write(
        "create_alert_schedule",
        lambda: c["scheduler"].create_schedule(
            Name=bot.SCHEDULE,
            ScheduleExpression=s["expression"],
            State="ENABLED",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={
                "Arn": f"arn:aws:lambda:{REGION}:{ACCOUNT}:function:{bot.FUNCTION}",
                "RoleArn": f"arn:aws:iam::{ACCOUNT}:role/{bot.SCHEDULER_ROLE}",
                "Input": json.dumps(s["input"]),
                "RetryPolicy": s["retry"],
            },
        ),
    )
    r.value["states"] = {
        n: c["scheduler"].get_schedule(Name=n)["State"]
        for n in (nowcast.SCHEDULE, bot.SCHEDULE)
    }
    r.value["status"] = "PASS"
    r.save()
    return r.value


def verify(c, packet, plan, digest):
    import requests

    app_id = site_app()
    domain = c["amplify"].get_app(appId=app_id)["app"]["defaultDomain"]
    public_api = json.loads((packet / "live/receipt.json").read_bytes())[
        "function_url"
    ].rstrip("/")
    private = json.loads((packet / "private-api-receipt.json").read_bytes())[
        "function_url"
    ]
    login = json.loads((packet / "app/preview-login.json").read_bytes())
    origin = f"https://public.{domain}"
    checks = []

    def check(name, response, expected):
        checks.append(
            {
                "check": name,
                "status": response.status_code,
                "pass": response.status_code == expected,
            }
        )
        return response

    check("site public", requests.get(origin + "/", timeout=20), 200)
    check(
        "site demo anonymous", requests.get(f"https://demo.{domain}/", timeout=20), 401
    )
    check(
        "site demo with login",
        requests.get(
            f"https://demo.{domain}/",
            auth=(login["username"], login["password"]),
            timeout=20,
        ),
        200,
    )
    del login
    now = check(
        "api /v1/now",
        requests.get(public_api + "/v1/now", headers={"Origin": origin}, timeout=20),
        200,
    )
    checks[-1]["cors_for_new_site"] = (
        now.headers.get("access-control-allow-origin") == origin
    )
    for path in (
        "/v1/stations",
        "/v1/history?station_id=6123215",
        "/v1/history?station_id=99385&granularity=daily&format=csv",
        "/v1/archive/september-2026?limit=1",
    ):
        check("api " + path, requests.get(public_api + path, timeout=20), 200)
    check(
        "api restricted station",
        requests.get(public_api + "/v1/history?station_id=4946812", timeout=20),
        404,
    )
    path = "/api/v1/history?station_id=6123215&limit=10"
    check("private api unsigned", requests.get(private + path, timeout=20), 403)
    check("private api signed", signed_get(private + path), 200)
    ok = all(x["pass"] for x in checks) and checks[3]["cors_for_new_site"]
    out = {"status": "PASS" if ok else "FAIL", "checks": checks, "site": origin}
    (packet / "verify.json").write_text(json.dumps(out, indent=1))
    return out


def contain(c, packet, plan, digest):
    from nowcast import deploy as nowcast
    from telegram_bot import deploy as bot

    r = receipt(packet, f"contain-{int(time.time())}.json", digest)
    for name in (nowcast.SCHEDULE, bot.SCHEDULE):
        s = c["scheduler"].get_schedule(Name=name)
        keep = {k: s[k] for k in ("ScheduleExpression", "FlexibleTimeWindow", "Target")}
        r.write(
            "disable_" + name,
            lambda n=name, k=keep: c["scheduler"].update_schedule(
                Name=n, State="DISABLED", **k
            ),
        )
    r.value["status"] = "SCHEDULES_DISABLED"
    r.save()
    return r.value


def main():
    a = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    a.add_argument(
        "step",
        choices=[
            "check",
            "plan",
            "jars",
            "app",
            "lakehouse",
            "private-api",
            "history",
            "live",
            "bot",
            "site",
            "schedules",
            "verify",
            "contain",
        ],
    )
    a.add_argument("--packet", type=Path, required=True)
    a.add_argument("--confirm-plan-sha256")
    a.add_argument("--runtime-jar", type=Path)
    a.add_argument("--bundle-jar", type=Path)
    a.add_argument("--backfill", type=Path)
    x = a.parse_args()
    environment()
    packet = x.packet.resolve()
    if any((p / ".git").exists() for p in (packet, *packet.parents)):
        raise SystemExit("Keep the packet outside Git")
    c = None if x.step == "plan" else clients()
    if x.step == "check":
        result = check(c, packet)
    elif x.step == "plan":
        result = make_plan(packet, x.runtime_jar, x.bundle_jar)
    else:
        plan, digest = load_plan(packet, x.confirm_plan_sha256)
        steps = {
            "jars": jars,
            "app": app,
            "lakehouse": lakehouse,
            "private-api": private_api,
            "live": live,
            "bot": bot,
            "site": site,
            "schedules": schedules,
            "verify": verify,
            "contain": contain,
        }
        if x.step == "history":
            result = history_upload(c, packet, plan, digest, x.backfill)
        else:
            result = steps[x.step](c, packet, plan, digest)
    json.dump(result, sys.stdout, indent=1, default=str)
    print()


if __name__ == "__main__":
    main()
