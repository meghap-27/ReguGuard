from flask import Flask, Response, jsonify, request, send_from_directory, session, stream_with_context
from flask_cors import CORS
import chromadb
import hashlib
import json
import queue
import uuid
import random
from datetime import datetime, timedelta
from pathlib import Path
import os
from dotenv import load_dotenv
from werkzeug.security import check_password_hash, generate_password_hash

load_dotenv()

REGULATIONS_GOV_API_KEY = os.getenv("REGULATIONS_GOV_API_KEY")
SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_ANON_KEY = os.getenv("SUPABASE_ANON_KEY")
SUPABASE_SERVICE_ROLE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY")
COMPANY_EMAIL = os.getenv("COMPANY_EMAIL", "admin@company.com").strip().lower()
COMPANY_PASSWORD_HASH = os.getenv(
    "COMPANY_PASSWORD_HASH",
    generate_password_hash(os.getenv("COMPANY_PASSWORD", "admin123"))
)



app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY", "reguguard-dev-secret-change-me")
CORS(app, supports_credentials=True)

FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"

event_clients = []


def publish_event(event_type, payload):
    message = {
        "type": event_type,
        "payload": payload,
        "timestamp": datetime.now().isoformat()
    }
    stale_clients = []
    for client in list(event_clients):
        try:
            client.put_nowait(message)
        except Exception:
            stale_clients.append(client)
    for client in stale_clients:
        if client in event_clients:
            event_clients.remove(client)


def event_stream():
    client = queue.Queue(maxsize=50)
    event_clients.append(client)
    try:
        yield f"event: connected\ndata: {json.dumps({'status': 'connected'})}\n\n"
        while True:
            try:
                message = client.get(timeout=25)
                yield f"event: {message['type']}\ndata: {json.dumps(message)}\n\n"
            except queue.Empty:
                yield ": keepalive\n\n"
    finally:
        if client in event_clients:
            event_clients.remove(client)


@app.route('/')
def serve_app():
    return send_from_directory(FRONTEND_DIR, "index.html")


@app.route('/<path:path>')
def serve_frontend_asset(path):
    target = FRONTEND_DIR / path
    if target.exists() and target.is_file():
        return send_from_directory(FRONTEND_DIR, path)
    return send_from_directory(FRONTEND_DIR, "index.html")


@app.route('/api/events', methods=['GET'])
def events():
    return Response(
        stream_with_context(event_stream()),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no"
        }
    )

# ── ChromaDB connection ───────────────────────────────────────────────────────
@app.before_request
def require_login():
    if request.method == "OPTIONS":
        return None

    if not request.path.startswith("/api/"):
        return None

    public_paths = {
        "/api/auth/login",
        "/api/auth/logout",
        "/api/auth/status",
        "/api/health"
    }
    if request.path in public_paths:
        return None

    if not session.get("authenticated"):
        return jsonify({"error": "Authentication required"}), 401

    return None


@app.route('/api/auth/status', methods=['GET'])
def auth_status():
    return jsonify({
        "authenticated": bool(session.get("authenticated")),
        "email": session.get("email", "")
    })


@app.route('/api/auth/login', methods=['POST'])
def auth_login():
    d = request.json or {}
    email = str(d.get("email", "")).strip().lower()
    password = str(d.get("password", ""))
    if email == COMPANY_EMAIL and check_password_hash(COMPANY_PASSWORD_HASH, password):
        session["authenticated"] = True
        session["email"] = email
        return jsonify({"authenticated": True, "email": email})
    return jsonify({"error": "Invalid company email or password"}), 401


@app.route('/api/auth/logout', methods=['POST'])
def auth_logout():
    session.clear()
    return jsonify({"authenticated": False})


client = chromadb.PersistentClient(path="./chroma_db")

class DeterministicEmbeddingFunction:
    """Fast local embeddings for dev; replace with a hosted embedding model in production."""

    def name(self):
        return "default"

    def __call__(self, input):
        return [self._embed(text) for text in input]

    def _embed(self, text):
        vector = [0.0] * 384
        for token in str(text).lower().split():
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            index = int.from_bytes(digest[:2], "big") % len(vector)
            sign = 1.0 if digest[2] % 2 == 0 else -1.0
            vector[index] += sign
        norm = sum(value * value for value in vector) ** 0.5 or 1.0
        return [value / norm for value in vector]


ef = DeterministicEmbeddingFunction()

regs_col     = client.get_or_create_collection("regulations", embedding_function=ef)
tasks_col    = client.get_or_create_collection("tasks",       embedding_function=ef)
activity_col = client.get_or_create_collection("activity",    embedding_function=ef)

# ── In-memory agents (not stored in ChromaDB) ─────────────────────────────────
AGENTS = [
    {
        "id": 1,
        "name": "Regulation Monitor",
        "status": "ACTIVE",
        "last_scan": "2 mins ago",
        "scans_today": 142,
        "icon": "🔍",
        "health": 98,
        "queue": 0,
        "description": "Continuously scrapes 83 official portals, legal feeds, and regulatory bulletins across EU, US, India and APAC in real-time.",
        "alerts_raised": 12
    },
    {
        "id": 2,
        "name": "Policy Comparator",
        "status": "ACTIVE",
        "last_scan": "5 mins ago",
        "scans_today": 89,
        "icon": "⚖️",
        "health": 94,
        "queue": 3,
        "description": "Uses semantic NLP to diff new regulations against your internal policy corpus, pinpointing exact clause-level gaps.",
        "alerts_raised": 8
    },
    {
        "id": 3,
        "name": "Risk Assessor",
        "status": "PROCESSING",
        "last_scan": "1 min ago",
        "scans_today": 67,
        "icon": "🛡️",
        "health": 87,
        "queue": 5,
        "description": "Scores compliance gaps by legal exposure, revenue impact, and remediation complexity. Generates prioritized action plans.",
        "alerts_raised": 5
    },
    {
        "id": 4,
        "name": "Workflow Executor",
        "status": "ACTIVE",
        "last_scan": "3 mins ago",
        "scans_today": 34,
        "icon": "⚡",
        "health": 99,
        "queue": 2,
        "description": "Auto-drafts policy updates, assigns tasks, sends alerts, and tracks resolution SLAs end-to-end.",
        "alerts_raised": 23
    }
]

COMPLIANCE_SCORE = {
    "overall": 67,
    "gdpr": 45,
    "rbi": 30,
    "ai_law": 55,
    "ccpa": 90,
    "soc2": 75,
    "pci_dss": 50,
    "dpdp": 20
}

SCAN_HISTORY = []

COMPANY_PROFILE = {
    "name": "Acme FinTech Solutions",
    "industry": "Fintech, SaaS",
    "regions": ["EU", "India", "US"],
    "data_types": ["personal data", "customer KYC", "transaction data"],
    "frameworks": ["GDPR", "DPDP", "RBI", "SOC2"],
    "departments": ["Legal", "Compliance", "Engineering"]
}

COMPANY_POLICIES = []
COMPLIANCE_FINDINGS = []

# ── Helper: convert ChromaDB result to list of dicts ─────────────────────────
def to_list(result):
    """Works for both collection.query() and collection.get() output."""
    items = []
    ids       = result.get("ids", [[]])[0]
    documents = result.get("documents", [[]])[0]
    metadatas = result.get("metadatas", [[]])[0]
    for i, doc_id in enumerate(ids):
        item = (metadatas[i] or {}).copy()
        item["id"]          = doc_id
        item["description"] = documents[i] if documents and i < len(documents) else ""
        items.append(item)
    return items


def normalize_get(result):
    """Wraps collection.get() output into the same shape as collection.query()."""
    return {
        "ids":       [result.get("ids", [])],
        "documents": [result.get("documents", [])],
        "metadatas": [result.get("metadatas", [])]
    }


def embed_text(text):
    return ef([text])[0]


def log_activity(agent_name, icon, event, severity="INFO", act_type="general"):
    """Append an entry to the activity ChromaDB collection."""
    act_id = f"act-{uuid.uuid4().hex[:8]}"
    try:
        activity_col.add(
            ids=[act_id],
            documents=[event],
            embeddings=[embed_text(event)],
            metadatas=[{
                "agent":    agent_name,
                "icon":     icon,
                "event":    event,
                "severity": severity,
                "type":     act_type,
                "time":     "Just now"
            }]
        )
    except Exception:
        pass  # activity log failures should never crash the main request


# ═══════════════════════════════════════════════════════════════════════════════
# REGULATIONS
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/regulations', methods=['GET'])
def get_regulations():
    q        = request.args.get('q', '').strip()
    reg_type = request.args.get('type', '').strip()
    status   = request.args.get('status', '').strip()
    severity = request.args.get('severity', '').strip()
    region   = request.args.get('region', '').strip()

    # Build ChromaDB metadata filter
    conditions = []
    if reg_type: conditions.append({"type":     {"$eq": reg_type}})
    if status:   conditions.append({"status":   {"$eq": status}})
    if severity: conditions.append({"severity": {"$eq": severity}})
    if region:   conditions.append({"region":   {"$eq": region}})

    where = {"$and": conditions} if len(conditions) > 1 else (conditions[0] if conditions else None)

    try:
        if q:
            # Semantic vector search
            result = regs_col.query(
                query_embeddings=[embed_text(q)],
                n_results=min(10, max(1, regs_col.count())),
                where=where
            )
        else:
            raw = regs_col.get(
                where=where,
                include=["documents", "metadatas"]
            )
            result = normalize_get(raw)

        data = to_list(result)
        return jsonify({"data": data, "total": len(data)})

    except Exception as e:
        return jsonify({"data": [], "total": 0, "error": str(e)}), 200


@app.route('/api/regulations/<reg_id>', methods=['GET'])
def get_regulation(reg_id):
    try:
        raw = regs_col.get(ids=[reg_id], include=["documents", "metadatas"])
        if not raw["ids"]:
            return jsonify({"error": "Not found"}), 404
        result = normalize_get(raw)
        return jsonify(to_list(result)[0])
    except Exception as e:
        return jsonify({"error": str(e)}), 404


@app.route('/api/regulations', methods=['POST'])
def create_regulation():
    d = request.json or {}
    reg_id = f"reg-{uuid.uuid4().hex[:8]}"
    try:
        regs_col.add(
            ids=[reg_id],
            documents=[d.get("description", d.get("title", ""))],
            embeddings=[embed_text(d.get("description", d.get("title", "")))],
            metadatas=[{
                "title":        d.get("title", ""),
                "type":         d.get("type", "OTHER"),
                "severity":     d.get("severity", "MEDIUM"),
                "status":       d.get("status", "NON_COMPLIANT"),
                "region":       d.get("region", "Global"),
                "date":         d.get("date", datetime.now().strftime("%Y-%m-%d")),
                "deadline":     d.get("deadline", ""),
                "impact_score": int(d.get("impact_score", 50))
            }]
        )
        log_activity("Regulation Monitor", "🔍",
                     f"New regulation '{d.get('title')}' added to database", "INFO", "detection")
        regulation = {"id": reg_id, **d}
        publish_event("regulation.created", regulation)
        publish_event("activity.updated", {"message": f"New regulation '{d.get('title')}' added"})
        return jsonify(regulation), 201
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ═══════════════════════════════════════════════════════════════════════════════
# TASKS
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/tasks', methods=['GET'])
def get_tasks():
    q        = request.args.get('q', '').strip()
    status   = request.args.get('status', '').strip()
    priority = request.args.get('priority', '').strip()
    dept     = request.args.get('department', '').strip()

    conditions = []
    if status:   conditions.append({"status":     {"$eq": status}})
    if priority: conditions.append({"priority":   {"$eq": priority}})
    if dept:     conditions.append({"department": {"$eq": dept}})

    where = {"$and": conditions} if len(conditions) > 1 else (conditions[0] if conditions else None)

    try:
        if q:
            result = tasks_col.query(
                query_embeddings=[embed_text(q)],
                n_results=min(20, max(1, tasks_col.count())),
                where=where
            )
        else:
            raw = tasks_col.get(
                where=where,
                include=["documents", "metadatas"]
            )
            result = normalize_get(raw)

        data = to_list(result)
        return jsonify({"data": data, "total": len(data)})

    except Exception as e:
        return jsonify({"data": [], "total": 0, "error": str(e)}), 200


@app.route('/api/tasks', methods=['POST'])
def create_task():
    d = request.json or {}
    task_id = f"task-{uuid.uuid4().hex[:8]}"
    title   = d.get("title", "Untitled Task")

    try:
        tasks_col.add(
            ids=[task_id],
            documents=[title],
            embeddings=[embed_text(title)],
            metadatas=[{
                "title":       title,
                "assignee":    d.get("assignee", ""),
                "priority":    d.get("priority", "MEDIUM"),
                "status":      "TODO",
                "due_date":    d.get("due_date", ""),
                "regulation":  d.get("regulation", ""),
                "department":  d.get("department", "Legal"),
                "progress":    0,
                "comments":    0,
                "created_at":  datetime.now().strftime("%Y-%m-%d")
            }]
        )
        log_activity("Workflow Executor", "⚡",
                     f"Task '{title}' created and assigned to {d.get('assignee', 'unassigned')}",
                     "INFO", "workflow")
        task = {"id": task_id, **d, "status": "TODO"}
        publish_event("task.created", task)
        publish_event("activity.updated", {"message": f"Task '{title}' created"})
        return jsonify(task), 201

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/tasks/<task_id>', methods=['PUT'])
def update_task(task_id):
    try:
        raw = tasks_col.get(ids=[task_id], include=["documents", "metadatas"])
        if not raw["ids"]:
            return jsonify({"error": "Not found"}), 404

        existing = (raw["metadatas"][0] or {}).copy()
        updates  = request.json or {}
        existing.update(updates)

        tasks_col.update(
            ids=[task_id],
            documents=[existing.get("title", "")],
            embeddings=[embed_text(existing.get("title", ""))],
            metadatas=[existing]
        )
        existing["id"] = task_id
        publish_event("task.updated", existing)
        return jsonify(existing)

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/tasks/<task_id>', methods=['DELETE'])
def delete_task(task_id):
    try:
        raw = tasks_col.get(ids=[task_id])
        if not raw["ids"]:
            return jsonify({"error": "Not found"}), 404
        tasks_col.delete(ids=[task_id])
        publish_event("task.deleted", {"id": task_id})
        return jsonify({"message": "Deleted", "id": task_id})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ═══════════════════════════════════════════════════════════════════════════════
# AGENTS
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/agents', methods=['GET'])
def get_agents():
    return jsonify({"data": AGENTS})


@app.route('/api/agents/<int:agent_id>/trigger', methods=['POST'])
def trigger_agent(agent_id):
    agent = next((a for a in AGENTS if a["id"] == agent_id), None)
    if not agent:
        return jsonify({"error": "Agent not found"}), 404

    agent["status"]       = "PROCESSING"
    agent["last_scan"]    = "Just now"
    agent["scans_today"] += 1

    log_activity(
        agent["name"], agent["icon"],
        f"Agent manually triggered — scan cycle #{agent['scans_today']} started",
        "INFO", "scan"
    )
    publish_event("agent.updated", agent)
    publish_event("activity.updated", {"message": f"{agent['name']} triggered"})
    return jsonify({"message": f"{agent['name']} triggered successfully", "agent": agent})


# ═══════════════════════════════════════════════════════════════════════════════
# ACTIVITY LOG
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/activity', methods=['GET'])
def get_activity():
    limit = int(request.args.get('limit', 10))
    try:
        count = activity_col.count()
        if count == 0:
            return jsonify({"data": [], "total": 0})

        raw = activity_col.get(include=["documents", "metadatas"])
        result = normalize_get(raw)
        data = to_list(result)
        data.reverse()  # most recent first
        return jsonify({"data": data[:limit], "total": len(data)})

    except Exception as e:
        return jsonify({"data": [], "total": 0, "error": str(e)}), 200


# ═══════════════════════════════════════════════════════════════════════════════
# SEMANTIC SEARCH (cross-collection)
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/search', methods=['GET'])
def semantic_search():
    q = request.args.get('q', '').strip()
    if not q:
        return jsonify({"error": "Query parameter 'q' is required"}), 400

    results = {"query": q, "regulations": [], "tasks": []}

    try:
        reg_count = regs_col.count()
        if reg_count > 0:
            reg_result = regs_col.query(
                query_embeddings=[embed_text(q)],
                n_results=min(5, reg_count)
            )
            results["regulations"] = to_list(reg_result)
    except Exception:
        pass

    try:
        task_count = tasks_col.count()
        if task_count > 0:
            task_result = tasks_col.query(
                query_embeddings=[embed_text(q)],
                n_results=min(5, task_count)
            )
            results["tasks"] = to_list(task_result)
    except Exception:
        pass

    return jsonify(results)


# ═══════════════════════════════════════════════════════════════════════════════
# DASHBOARD STATS
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/dashboard-stats', methods=['GET'])
def get_dashboard_stats():
    try:
        raw_regs  = regs_col.get(include=["metadatas"])
        raw_tasks = tasks_col.get(include=["metadatas"])

        all_regs  = raw_regs.get("metadatas", [])  or []
        all_tasks = raw_tasks.get("metadatas", []) or []

        non_compliant  = sum(1 for r in all_regs  if r and r.get("status") == "NON_COMPLIANT")
        partial        = sum(1 for r in all_regs  if r and r.get("status") == "PARTIAL")
        compliant      = sum(1 for r in all_regs  if r and r.get("status") == "COMPLIANT")
        open_tasks     = sum(1 for t in all_tasks if t and t.get("status") != "DONE")
        critical_tasks = sum(1 for t in all_tasks if t and t.get("priority") == "CRITICAL")
        active_agents  = sum(1 for a in AGENTS if a["status"] == "ACTIVE")
        processing     = sum(1 for a in AGENTS if a["status"] == "PROCESSING")
        total_scans    = sum(a["scans_today"] for a in AGENTS)

        return jsonify({
            "total_regulations":  len(all_regs),
            "non_compliant":      non_compliant,
            "partial_compliant":  partial,
            "compliant":          compliant,
            "open_tasks":         open_tasks,
            "critical_tasks":     critical_tasks,
            "active_agents":      active_agents,
            "processing_agents":  processing,
            "compliance_score":   COMPLIANCE_SCORE["overall"],
            "regions_monitored":  len(set(r["region"] for r in all_regs if r and r.get("region"))),
            "total_scans_today":  total_scans
        })

    except Exception as e:
        return jsonify({
            "total_regulations": 0, "non_compliant": 0, "partial_compliant": 0,
            "compliant": 0, "open_tasks": 0, "critical_tasks": 0,
            "active_agents": 3, "processing_agents": 1,
            "compliance_score": COMPLIANCE_SCORE["overall"],
            "regions_monitored": 0, "total_scans_today": 0,
            "error": str(e)
        }), 200


# ═══════════════════════════════════════════════════════════════════════════════
# COMPLIANCE SCORE
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/compliance-score', methods=['GET'])
def get_compliance_score():
    return jsonify(COMPLIANCE_SCORE)


@app.route('/api/compliance-score', methods=['PUT'])
def update_compliance_score():
    updates = request.json or {}
    COMPLIANCE_SCORE.update(updates)
    publish_event("score.updated", COMPLIANCE_SCORE)
    return jsonify(COMPLIANCE_SCORE)


# ═══════════════════════════════════════════════════════════════════════════════
# SCAN
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/scan', methods=['POST'])
def run_scan():
    scan_id      = f"SCAN-{random.randint(10000, 99999)}"
    regs_checked = random.randint(40, 60)
    new_findings = random.randint(0, 3)

    scan = {
        "scan_id":             scan_id,
        "status":              "success",
        "message":             "Full regulatory scan completed",
        "regulations_checked": regs_checked,
        "new_findings":        new_findings,
        "timestamp":           datetime.now().isoformat(),
        "sources": ["EUR-Lex", "RBI Portal", "FTC.gov", "ICO.org.uk", "MeitY.gov.in"]
    }

    SCAN_HISTORY.append(scan)

    log_activity(
        "Regulation Monitor", "🔍",
        f"Full scan {scan_id}: {regs_checked} regulations checked, {new_findings} new findings",
        "INFO" if new_findings == 0 else "HIGH",
        "scan"
    )
    publish_event("scan.completed", scan)
    publish_event("activity.updated", {"message": scan["message"], "scan_id": scan_id})
    return jsonify(scan)


@app.route('/api/scan/history', methods=['GET'])
def scan_history():
    return jsonify({"data": SCAN_HISTORY[-10:], "total": len(SCAN_HISTORY)})


# ═══════════════════════════════════════════════════════════════════════════════
# ANALYTICS
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/company-profile', methods=['GET', 'PUT'])
def company_profile():
    global COMPANY_PROFILE

    if request.method == 'GET':
        return jsonify(COMPANY_PROFILE)

    updates = request.json or {}
    COMPANY_PROFILE = {
        "name": str(updates.get("name", COMPANY_PROFILE.get("name", ""))).strip(),
        "industry": str(updates.get("industry", COMPANY_PROFILE.get("industry", ""))).strip(),
        "regions": updates.get("regions", COMPANY_PROFILE.get("regions", [])) or [],
        "data_types": updates.get("data_types", COMPANY_PROFILE.get("data_types", [])) or [],
        "frameworks": updates.get("frameworks", COMPANY_PROFILE.get("frameworks", [])) or [],
        "departments": updates.get("departments", COMPANY_PROFILE.get("departments", [])) or []
    }
    publish_event("company.updated", COMPANY_PROFILE)
    log_activity("Policy Comparator", "POL", "Company profile updated", "INFO", "company")
    return jsonify(COMPANY_PROFILE)


@app.route('/api/company-policies', methods=['GET', 'POST'])
def company_policies():
    if request.method == 'GET':
        return jsonify({"data": COMPANY_POLICIES, "total": len(COMPANY_POLICIES)})

    d = request.json or {}
    title = str(d.get("title", "")).strip()
    content = str(d.get("content", "")).strip()
    if not title or not content:
        return jsonify({"error": "Policy title and content are required"}), 400

    policy = {
        "id": f"policy-{uuid.uuid4().hex[:8]}",
        "title": title,
        "framework": str(d.get("framework", "GENERAL")).strip() or "GENERAL",
        "department": str(d.get("department", "Legal")).strip() or "Legal",
        "content": content,
        "review_status": "NEEDS REVIEW",
        "updated_at": datetime.now().strftime("%Y-%m-%d")
    }
    COMPANY_POLICIES.insert(0, policy)
    publish_event("policy.created", policy)
    log_activity("Policy Comparator", "POL", f"Company policy '{title}' added", "INFO", "policy")
    return jsonify(policy), 201


@app.route('/api/compliance-findings', methods=['GET'])
def compliance_findings():
    return jsonify({"data": COMPLIANCE_FINDINGS, "total": len(COMPLIANCE_FINDINGS)})


@app.route('/api/compliance-check', methods=['POST'])
def compliance_check():
    COMPLIANCE_FINDINGS.clear()

    if not COMPANY_POLICIES:
        return jsonify({"error": "Add at least one company policy before running a check"}), 400

    for policy in COMPANY_POLICIES:
        content = policy.get("content", "").lower()
        framework = policy.get("framework", "GENERAL")
        checks = [
            ("retention", "Retention period should be explicit and justified.", "Define a retention schedule and review trigger."),
            ("delete", "Deletion request handling should be documented.", "Add owner, SLA, and verification steps for deletion requests."),
            ("consent", "Consent or lawful basis may need clearer wording.", "Map each data use to consent or another lawful basis."),
            ("breach", "Breach notification process is missing or unclear.", "Add incident notification timelines and escalation owners.")
        ]
        policy_findings = []
        for keyword, description, recommendation in checks:
            if keyword not in content:
                finding = {
                    "id": f"finding-{uuid.uuid4().hex[:8]}",
                    "policy_id": policy["id"],
                    "framework": framework,
                    "regulation": policy["title"],
                    "severity": "HIGH" if keyword in {"delete", "breach"} else "MEDIUM",
                    "status": "NEEDS_REVIEW",
                    "description": description,
                    "recommendation": recommendation,
                    "created_at": datetime.now().strftime("%Y-%m-%d")
                }
                policy_findings.append(finding)
                COMPLIANCE_FINDINGS.append(finding)

        policy["review_status"] = "REVIEWED" if not policy_findings else "NEEDS REVIEW"
        policy["updated_at"] = datetime.now().strftime("%Y-%m-%d")

    publish_event("findings.updated", {"total": len(COMPLIANCE_FINDINGS)})
    log_activity(
        "Risk Assessor",
        "RISK",
        f"Company compliance check completed with {len(COMPLIANCE_FINDINGS)} finding(s)",
        "INFO" if not COMPLIANCE_FINDINGS else "HIGH",
        "assessment"
    )
    return jsonify({"data": COMPLIANCE_FINDINGS, "total": len(COMPLIANCE_FINDINGS)})


@app.route('/api/analytics/risk-trend', methods=['GET'])
def risk_trend():
    trend = []
    score = 72
    for i in range(30):
        date   = (datetime.now() - timedelta(days=29 - i)).strftime("%Y-%m-%d")
        score += random.randint(-3, 4)
        score  = max(30, min(95, score))
        trend.append({
            "date":     date,
            "score":    score,
            "critical": random.randint(1, 4),
            "high":     random.randint(2, 6)
        })
    return jsonify({"data": trend})


@app.route('/api/analytics/region-breakdown', methods=['GET'])
def region_breakdown():
    try:
        raw      = regs_col.get(include=["metadatas"])
        all_regs = raw.get("metadatas", []) or []

        regions = {}
        for r in all_regs:
            if not r:
                continue
            reg = r.get("region", "Unknown")
            if reg not in regions:
                regions[reg] = {"region": reg, "total": 0, "compliant": 0,
                                "non_compliant": 0, "partial": 0}
            regions[reg]["total"] += 1
            s = r.get("status", "")
            if s == "COMPLIANT":       regions[reg]["compliant"]     += 1
            elif s == "NON_COMPLIANT": regions[reg]["non_compliant"] += 1
            else:                      regions[reg]["partial"]        += 1

        return jsonify({"data": list(regions.values())})

    except Exception as e:
        return jsonify({"data": [], "error": str(e)}), 200


# ═══════════════════════════════════════════════════════════════════════════════
# HEALTH CHECK
# ═══════════════════════════════════════════════════════════════════════════════

@app.route('/api/health', methods=['GET'])
def health():
    try:
        reg_count  = regs_col.count()
        task_count = tasks_col.count()
        act_count  = activity_col.count()
        db_status  = "connected"
    except Exception:
        reg_count  = task_count = act_count = 0
        db_status  = "error"

    return jsonify({
        "status":   "healthy",
        "version":  "2.0.0",
        "database": db_status,
        "collections": {
            "regulations": reg_count,
            "tasks":       task_count,
            "activity":    act_count
        },
        "agents_online": sum(1 for a in AGENTS if a["status"] != "OFFLINE"),
        "timestamp":     datetime.now().isoformat()
    })


# ═══════════════════════════════════════════════════════════════════════════════
# RUN
# ═══════════════════════════════════════════════════════════════════════════════

if __name__ == '__main__':
    app.run(debug=True, host="0.0.0.0", port=5000, threaded=True)
