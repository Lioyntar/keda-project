"""
Ένα πείραμα στο Online Boutique με μία εντολή.

    python scripts/run_boutique.py none --scenario scenarios/boutique-calibration.json   (χωρίς autoscaler)
    python scripts/run_boutique.py keda --scenario scenarios/boutique-main.json         (k8s/boutique/autoscaling/keda.yaml)
    python scripts/run_boutique.py hpa  --scenario scenarios/boutique-main.json         (k8s/boutique/autoscaling/hpa.yaml)

Προϋπόθεση: σε άλλο τερματικό τρέχει
    kubectl port-forward -n monitoring svc/monitoring-kube-prometheus-prometheus 9090:9090

Τι κάνει:
  1. Σβήνει autoscalers στο namespace boutique, βάζει κάθε υπηρεσία σε 1 replica, σταματά τον
     ενσωματωμένο loadgenerator (για να μην προσθέτει δική του κίνηση).
  2. Εφαρμόζει τον autoscaler του mode (αν υπάρχει).
  3. Ξεκινά τους χρήστες (Job "locust") με το σενάριο, και κάθε 2 s γράφει: χρήστες, αιτήματα/s,
     καθυστέρηση p50/p95/p99, σφάλματα, replicas και CPU κάθε υπηρεσίας, αποφάσεις του autoscaler.
  4. Σώζει τα πάντα στο results/boutique-<mode>_<ημερομηνία>/
"""
import argparse
import csv
import json
import math
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime

import requests
from kubernetes import client, config

NS = "boutique"
PROM = "http://localhost:9090"
ROUTE = 'envoy_cluster_name="httproute/boutique/frontend/rule/0"'
SERVICES = ["frontend", "productcatalogservice", "currencyservice", "cartservice", "recommendationservice",
            "adservice", "checkoutservice", "shippingservice", "paymentservice", "emailservice", "redis-cart"]

QUERIES = {
    "rps": f"sum(rate(envoy_cluster_upstream_rq_total{{{ROUTE}}}[30s]))",
    "p50_ms": f"histogram_quantile(0.50, sum by (le) (rate(envoy_cluster_upstream_rq_time_bucket{{{ROUTE}}}[30s])))",
    "p95_ms": f"histogram_quantile(0.95, sum by (le) (rate(envoy_cluster_upstream_rq_time_bucket{{{ROUTE}}}[30s])))",
    "p99_ms": f"histogram_quantile(0.99, sum by (le) (rate(envoy_cluster_upstream_rq_time_bucket{{{ROUTE}}}[30s])))",
    "err_rps": f'sum(rate(envoy_cluster_upstream_rq_xx{{{ROUTE},envoy_response_code_class="5"}}[30s])) or vector(0)',
}

_SUFFIX = {"n": 1e-9, "u": 1e-6, "m": 1e-3, "k": 1e3, "Ki": 1024.0, "Mi": 1024.0 ** 2, "Gi": 1024.0 ** 3}


def parse_quantity(q):
    if q is None:
        return None
    s = str(q).strip()
    for suf in ("Ki", "Mi", "Gi", "n", "u", "m", "k"):
        if s.endswith(suf):
            return float(s[: -len(suf)]) * _SUFFIX[suf]
    return float(s)


def kubectl(*args, check=True, input_text=None, quiet=False):
    if not quiet:
        print("  $ kubectl " + " ".join(args))
    res = subprocess.run(["kubectl", *args], capture_output=True, text=True, input=input_text,
                         encoding="utf-8", errors="replace")
    if res.returncode != 0 and check:
        print("    " + res.stderr.strip())
        sys.exit(f"kubectl {' '.join(args)} failed")
    return res


def prom(query):
    try:
        r = requests.get(f"{PROM}/api/v1/query", params={"query": query}, timeout=3).json()
        res = r.get("data", {}).get("result", [])
        if not res:
            return None
        v = float(res[0]["value"][1])
        return None if math.isnan(v) else v
    except Exception:
        return None


def users_at(scenario, t):
    start = 0.0
    for ph in scenario["phases"]:
        if t < start + ph["duration"]:
            if "users" in ph:
                return ph["users"], ph["name"]
            frac = (t - start) / ph["duration"]
            return round(ph["from"] + (ph["to"] - ph["from"]) * frac), ph["name"]
        start += ph["duration"]
    return 0, "end"


def deploy_of(pod_name):
    parts = pod_name.rsplit("-", 2)
    return parts[0] if len(parts) == 3 else pod_name


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", help="none | keda | hpa | <όνομα αρχείου στο k8s/boutique/autoscaling>")
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--tail", type=int, default=90, help="seconds to keep measuring after the users stop")
    args = ap.parse_args()

    scenario = json.load(open(args.scenario))
    duration = sum(p["duration"] for p in scenario["phases"])
    as_file = None if args.mode == "none" else f"k8s/boutique/autoscaling/{args.mode}.yaml"
    if as_file and not os.path.exists(as_file):
        sys.exit(f"Δεν υπάρχει το {as_file}")
    if prom("up") is None:
        sys.exit("Δεν βρίσκω το Prometheus στο localhost:9090. Τρέχει το port-forward;")
    config.load_kube_config()
    apps, core, custom = client.AppsV1Api(), client.CoreV1Api(), client.CustomObjectsApi()
    hpa_api, batch = client.AutoscalingV2Api(), client.BatchV1Api()
    print(f"Mode {args.mode}, scenario {args.scenario} ({duration}s)")

    # --- 1. Reset ---
    print("\n[1] Reset")
    kubectl("delete", "job", "locust", "-n", NS, "--ignore-not-found", "--wait=true")
    kubectl("delete", "scaledobject", "--all", "-n", NS, "--ignore-not-found")
    kubectl("delete", "hpa", "--all", "-n", NS, "--ignore-not-found")
    kubectl("scale", "deployment/loadgenerator", "--replicas=0", "-n", NS)
    for s in SERVICES:
        kubectl("scale", f"deployment/{s}", "--replicas=1", "-n", NS, quiet=True)
    t0 = time.time()
    while time.time() - t0 < 300:
        deps = {d.metadata.name: d for d in apps.list_namespaced_deployment(NS).items}
        pods = core.list_namespaced_pod(NS).items
        terminating = [p for p in pods if p.metadata.deletion_timestamp is not None]
        if all((deps[s].status.ready_replicas or 0) == 1 for s in SERVICES) and not terminating:
            break
        time.sleep(3)
    print(f"  all services at 1 replica ({time.time() - t0:.0f}s)")

    # --- 2. Autoscaler ---
    if as_file:
        print("\n[2] Apply autoscaler")
        kubectl("apply", "-f", as_file)
        print("  waiting until every autoscaler reads its metrics...", end="", flush=True)
        t1 = time.time()
        while time.time() - t1 < 240:
            try:
                hs = hpa_api.list_namespaced_horizontal_pod_autoscaler(NS).items
                if hs and all(h.status.current_metrics for h in hs):
                    print(f" OK ({time.time() - t1:.0f}s): " + ", ".join(h.metadata.name for h in hs))
                    break
            except Exception:
                pass
            print(".", end="", flush=True)
            time.sleep(3)
        else:
            kubectl("get", "hpa", "-n", NS, check=False)
            kubectl("get", "scaledobject", "-n", NS, check=False)
            sys.exit("\nΟ autoscaler δεν παίρνει μετρήσεις - δες την έξοδο παραπάνω.")
    print("  settling 30s (Prometheus rate windows empty out)...")
    time.sleep(30)

    # --- 3. Χρήστες ---
    run_dir = os.path.join("results", f"boutique-{args.mode}_{datetime.now():%Y%m%d_%H%M%S}")
    os.makedirs(run_dir)
    shutil.copy(args.scenario, run_dir)
    if as_file:
        shutil.copy(as_file, run_dir)
    cm = kubectl("create", "configmap", "locust-scenario", "-n", NS,
                 "--from-file=locustfile.py=k8s/boutique/locust/locustfile.py",
                 f"--from-file=scenario.json={args.scenario}", "--dry-run=client", "-o", "yaml", quiet=True)
    if not cm.stdout:
        sys.exit("Δεν φτιάχτηκε το ConfigMap του σεναρίου.")
    kubectl("apply", "-f", "-", input_text=cm.stdout)
    kubectl("apply", "-f", "k8s/boutique/locust-job.yaml")

    print("  waiting for the locust pod to start...", end="", flush=True)
    start = None
    for _ in range(120):
        pods = core.list_namespaced_pod(NS, label_selector="job-name=locust").items
        if pods and pods[0].status.phase == "Running":
            start = time.time()
            break
        if pods and pods[0].status.phase == "Failed":
            sys.exit("\nTo locust pod απέτυχε: kubectl logs -n boutique job/locust")
        print(".", end="", flush=True)
        time.sleep(2)
    if start is None:
        sys.exit("\nΤο locust pod δεν ξεκίνησε σε 4 λεπτά.")
    print(" started")

    fields = ["t", "users", "phase", *QUERIES.keys()]
    for s in SERVICES:
        fields += [f"rep_{s}", f"ready_{s}", f"cpu_{s}", f"hpa_desired_{s}", f"hpa_metric_{s}"]
    fields.append("cpu_locust")
    f = open(os.path.join(run_dir, "samples.csv"), "w", newline="")
    w = csv.DictWriter(f, fieldnames=fields)
    w.writeheader()
    end_at = start + duration + args.tail
    print(f"[3] Measuring for {duration + args.tail}s -> {run_dir}")
    next_t = time.time()
    while time.time() < end_at:
        t = time.time() - start
        users, phase = users_at(scenario, t)
        row = dict(t=round(t, 1), users=users, phase=phase)
        for k, q in QUERIES.items():
            v = prom(q)
            row[k] = "" if v is None else round(v, 3)
        try:
            for d in apps.list_namespaced_deployment(NS).items:
                if d.metadata.name in SERVICES:
                    row[f"rep_{d.metadata.name}"] = d.spec.replicas or 0
                    row[f"ready_{d.metadata.name}"] = d.status.ready_replicas or 0
        except Exception as e:
            print(f"\n  deployments: {e}")
        try:
            pm = custom.list_namespaced_custom_object("metrics.k8s.io", "v1beta1", NS, "pods")
            cpu = {}
            for it in pm.get("items", []):
                dep = deploy_of(it["metadata"]["name"])
                cpu[dep] = cpu.get(dep, 0) + sum(parse_quantity(c["usage"]["cpu"]) for c in it["containers"])
            for dep, v in cpu.items():
                key = f"cpu_{dep}"
                if key in fields:
                    row[key] = round(v, 3)
        except Exception as e:
            print(f"\n  pod metrics: {e}")
        try:
            for h in hpa_api.list_namespaced_horizontal_pod_autoscaler(NS).items:
                tgt = h.spec.scale_target_ref.name
                if tgt in SERVICES:
                    row[f"hpa_desired_{tgt}"] = h.status.desired_replicas
                    for m in h.status.current_metrics or []:
                        if m.type == "Resource" and m.resource is not None:
                            row[f"hpa_metric_{tgt}"] = m.resource.current.average_utilization
                        elif m.type == "External" and m.external is not None:
                            c = m.external.current
                            v = parse_quantity(c.average_value or c.value)
                            row[f"hpa_metric_{tgt}"] = round(v, 3) if v is not None and abs(v) < 1e9 else ""
                        break
        except Exception as e:
            print(f"\n  hpa: {e}")
        w.writerow(row)
        f.flush()
        print(f"\r  t={t:5.0f}s users={users:4d} rps={row['rps'] or 0:7.1f} p95={row['p95_ms'] or 0:7.0f}ms "
              f"frontend={row.get('rep_frontend', '?')} recommendation={row.get('rep_recommendationservice', '?')}  ",
              end="", flush=True)
        next_t += args.interval
        time.sleep(max(0.0, next_t - time.time()))
    f.close()

    # --- 4. Αποθήκευση ---
    log = kubectl("logs", "-n", NS, "job/locust", "--tail=60", check=False, quiet=True)
    open(os.path.join(run_dir, "locust_summary.txt"), "w", encoding="utf-8").write(log.stdout + log.stderr)
    json.dump(dict(mode=args.mode, scenario=args.scenario, interval=args.interval, tail=args.tail,
                   started_local=datetime.now().isoformat(timespec="seconds")),
              open(os.path.join(run_dir, "meta.json"), "w"), indent=2)
    print(f"\n\n[4] Saved. Next: python scripts/analyze_boutique.py {run_dir}")


if __name__ == "__main__":
    main()
