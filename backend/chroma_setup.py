import chromadb
import hashlib

client = chromadb.PersistentClient(path="./chroma_db")

class DeterministicEmbeddingFunction:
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

regs = client.get_or_create_collection("regulations")
tasks = client.get_or_create_collection("tasks")
activity = client.get_or_create_collection("activity")

regs.add(
    ids=["reg-1","reg-2","reg-3"],
    documents=[
        "GDPR Article 17: data deletion within 48 hours",
        "RBI Digital Lending: video KYC verification mandatory",
        "EU AI Act: high-risk AI system classification required",
    ],
    embeddings=ef([
        "GDPR Article 17: data deletion within 48 hours",
        "RBI Digital Lending: video KYC verification mandatory",
        "EU AI Act: high-risk AI system classification required",
    ]),
    metadatas=[
        {"title":"GDPR Article 17","type":"GDPR","severity":"HIGH",
         "status":"NON_COMPLIANT","region":"EU","impact_score":82},
        {"title":"RBI Digital Lending v2.0","type":"RBI","severity":"CRITICAL",
         "status":"PARTIAL","region":"India","impact_score":95},
        {"title":"EU AI Act High Risk","type":"AI_LAW","severity":"HIGH",
         "status":"NON_COMPLIANT","region":"EU","impact_score":78},
    ]
)

print("ChromaDB seeded. Collections ready.")
