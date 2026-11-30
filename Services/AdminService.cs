using MongoDB.Driver;
using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Acczite20.MongoDocuments;
using Acczite20.Data;
using MongoDB.Bson;

namespace Acczite20.Services
{
    public class AdminService
    {
        private readonly SessionManager _session;
        private readonly MongoService _mongoService;

        public AdminService(SessionManager session, MongoService mongoService)
        {
            _session = session;
            _mongoService = mongoService;
        }

        private IMongoDatabase GetDatabase() => _mongoService.GetDatabase();

        public async Task<List<AdminProductDocument>> GetProductsAsync()
        {
            var db = GetDatabase();
            var collection = db.GetCollection<AdminProductDocument>("products");

            // No organisation selected: show nothing rather than every organisation's records.
            if (!ObjectId.TryParse(_session.OrganizationObjectId, out var orgId))
                return new List<AdminProductDocument>();

            var filter = Builders<AdminProductDocument>.Filter.Eq(x => x.OrganizationId, orgId);

            return await collection.Find(filter).ToListAsync();
        }

        public async Task<List<AdminInventoryDocument>> GetInventoryAsync()
        {
            var db = GetDatabase();
            var collection = db.GetCollection<AdminInventoryDocument>("admininventories");

            // No organisation selected: show nothing rather than every organisation's records.
            if (!ObjectId.TryParse(_session.OrganizationObjectId, out var orgId))
                return new List<AdminInventoryDocument>();

            var filter = Builders<AdminInventoryDocument>.Filter.Eq(x => x.OrganizationId, orgId);

            return await collection.Find(filter).ToListAsync();
        }
    }
}
