import dotenv from "dotenv";
import express from "express";
import path from "path";
import { fileURLToPath } from "url";
import { PrismaClient } from "@prisma/client";

dotenv.config();

// --- Prisma client ---
const prisma = new PrismaClient({
  log: ["warn", "error"],
  datasources: { db: { url: process.env.DATABASE_URL } },
});

const app = express();
app.use(express.json());

// --- Static frontend ---
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
app.use(express.static(path.join(__dirname, "public")));

// Routes
app.get("/", (req, res) =>
  res.sendFile(path.join(__dirname, "public", "index.html"))
);

// --- CRUD API for Queries ---

// Create query
app.post("/api/queries", async (req, res) => {
  try {
    const { term, min, max } = req.body;
    const query = await prisma.query.create({
      data: { term, min: parseInt(min), max: parseInt(max) },
    });
    res.json(query);
  } catch (err) {
    res.status(500).json({ error: "Insert failed" });
  }
});

// Read queries
app.get("/api/queries", async (req, res) => {
  try {
    const queries = await prisma.query.findMany({ orderBy: { id: "asc" } });
    res.json(queries);
  } catch {
    res.status(500).json({ error: "Fetch failed" });
  }
});

// Update query
app.put("/api/queries/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { term, min, max } = req.body;
    const query = await prisma.query.update({
      where: { id: parseInt(id) },
      data: { term, min: parseInt(min), max: parseInt(max) },
    });
    res.json(query);
  } catch {
    res.status(500).json({ error: "Update failed" });
  }
});

// Delete query
app.delete("/api/queries/:id", async (req, res) => {
  try {
    const { id } = req.params;
    await prisma.query.delete({ where: { id: parseInt(id) } });
    res.sendStatus(204);
  } catch {
    res.status(500).json({ error: "Delete failed" });
  }
});

// --- CRUD API for Keywords ---

// Create keyword
app.post("/api/queries/:id/keywords", async (req, res) => {
  try {
    const { id } = req.params;
    const { word } = req.body;
    const keyword = await prisma.keyword.create({
      data: { word, queryId: parseInt(id) },
    });
    res.json(keyword);
  } catch (err) {
    res.status(500).json({ error: "Insert keyword failed" });
  }
});

// Read keywords
app.get("/api/queries/:id/keywords", async (req, res) => {
  try {
    const { id } = req.params;
    const keywords = await prisma.keyword.findMany({
      where: { queryId: parseInt(id) },
      orderBy: { id: "asc" },
    });
    res.json(keywords);
  } catch {
    res.status(500).json({ error: "Fetch keywords failed" });
  }
});

// Delete keyword
app.delete("/api/keywords/:id", async (req, res) => {
  try {
    const { id } = req.params;
    await prisma.keyword.delete({ where: { id: parseInt(id) } });
    res.sendStatus(204);
  } catch {
    res.status(500).json({ error: "Delete keyword failed" });
  }
});

// Start server
app.listen(3000, () =>
  console.log("✅ CRUD app running at http://localhost:3000")
);
