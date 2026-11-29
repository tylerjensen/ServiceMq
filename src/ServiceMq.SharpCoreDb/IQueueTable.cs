#nullable enable

using System.Collections.Generic;
using SharpCoreDB.Interfaces;

namespace ServiceMq
{
    /// <summary>
    /// The slice of SharpCoreDB that <see cref="SharpCoreDbMessageStore"/> actually uses.
    /// Exists so tests can wrap the real table and inject failures or tampered rows at exact
    /// points (see the internal constructor on the store); production code always gets
    /// <see cref="SharpCoreDbQueueTable"/>.
    /// </summary>
    internal interface IQueueTable
    {
        Dictionary<string, object>? FindByPrimaryKey(object key);
        void Insert(Dictionary<string, object> row);
        bool UpdateByPrimaryKey(object key, Dictionary<string, object> updates);
        bool DeleteByPrimaryKey(object key);
        List<Dictionary<string, object>> Select();
        /// <summary>
        /// Flushes this table's storage engine — the durability barrier for the caller's row.
        /// Deliberately NOT <c>IDatabase.Flush()</c>: that also rewrites the whole database's
        /// metadata (every table's schema as JSON plus <c>meta.dat</c>) on every call, which the
        /// provider paid per durable operation before 8.0.0. Schema changes go through
        /// <see cref="SaveSchema"/>, which the store calls once at open and after compaction.
        /// </summary>
        void Flush();

        /// <summary>
        /// Persists the database schema (<c>meta.dat</c>) so a reopen can find the tables. This is
        /// the expensive whole-database <c>IDatabase.Flush()</c>, so it is reserved for the points
        /// where the schema actually changed: opening a store and swapping in a compacted table.
        /// </summary>
        void SaveSchema();
    }

    internal sealed class SharpCoreDbQueueTable(IDatabase database, ITable table) : IQueueTable
    {
        public Dictionary<string, object>? FindByPrimaryKey(object key) => table.FindByPrimaryKey(key);
        public void Insert(Dictionary<string, object> row) => table.Insert(row);
        public bool UpdateByPrimaryKey(object key, Dictionary<string, object> updates) => table.UpdateByPrimaryKey(key, updates);
        public bool DeleteByPrimaryKey(object key) => table.DeleteByPrimaryKey(key);
        public List<Dictionary<string, object>> Select() => table.Select();
        public void Flush() => table.Flush();
        public void SaveSchema() => database.Flush();
    }
}
