using IJsonObject = System.Collections.Generic.IDictionary<string, object>;
using JsonObject = System.Collections.Generic.Dictionary<string, object>;
using System;
using System.Collections.Generic;
using System.IO;
using System.Data.SQLite;
using Newtonsoft.Json;
namespace Bridge.Core
{
    public sealed class SqliteJournal : IJournal
    {
        readonly SQLiteConnection db; readonly object gate = new object();
        public SqliteJournal(string path) { Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))); db = new SQLiteConnection("Data Source=" + path); db.Open(); using (var cmd = db.CreateCommand()) { cmd.CommandText = "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS parents(id TEXT PRIMARY KEY,json TEXT NOT NULL); CREATE TABLE IF NOT EXISTS transitions(seq INTEGER PRIMARY KEY AUTOINCREMENT,parent_id TEXT NOT NULL,stamp TEXT NOT NULL,state TEXT NOT NULL,reason TEXT,json TEXT NOT NULL);"; cmd.ExecuteNonQuery(); } }
        public bool TryInsert(ParentRecord p) { lock (gate) { using (var tx = db.BeginTransaction()) { using (var cmd = db.CreateCommand()) { cmd.Transaction = tx; cmd.CommandText = "INSERT OR IGNORE INTO parents VALUES($id,$json)"; cmd.Parameters.AddWithValue("$id", p.Order.Id); cmd.Parameters.AddWithValue("$json", JsonConvert.SerializeObject(p)); if (cmd.ExecuteNonQuery() == 0) return false; } Append(p, "Received", tx); tx.Commit(); return true; } } }
        public void Save(ParentRecord p, string reason) { lock (gate) { using (var tx = db.BeginTransaction()) { using (var cmd = db.CreateCommand()) { cmd.Transaction = tx; cmd.CommandText = "UPDATE parents SET json=$json WHERE id=$id"; cmd.Parameters.AddWithValue("$id", p.Order.Id); cmd.Parameters.AddWithValue("$json", JsonConvert.SerializeObject(p)); if (cmd.ExecuteNonQuery() != 1) throw new InvalidOperationException("Missing parent journal"); } Append(p, reason, tx); tx.Commit(); } } }
        void Append(ParentRecord p, string reason, SQLiteTransaction tx) { using (var cmd = db.CreateCommand()) { cmd.Transaction = tx; cmd.CommandText = "INSERT INTO transitions(parent_id,stamp,state,reason,json) VALUES($id,$stamp,$state,$reason,$json)"; cmd.Parameters.AddWithValue("$id", p.Order.Id); cmd.Parameters.AddWithValue("$stamp", p.Updated.ToString("O")); cmd.Parameters.AddWithValue("$state", p.State.ToString()); cmd.Parameters.AddWithValue("$reason", reason); cmd.Parameters.AddWithValue("$json", JsonConvert.SerializeObject(p)); cmd.ExecuteNonQuery(); } }
        public IReadOnlyList<ParentRecord> Load() { lock (gate) { var rows = new List<ParentRecord>(); using (var cmd = db.CreateCommand()) { cmd.CommandText = "SELECT json FROM parents"; using (var r = cmd.ExecuteReader()) while (r.Read()) rows.Add(JsonConvert.DeserializeObject<ParentRecord>(r.GetString(0))); } return rows; } }
        public void Dispose() { db.Dispose(); }
    }
}