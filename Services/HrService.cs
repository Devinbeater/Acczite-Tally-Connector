using MongoDB.Driver;
using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Acczite20.MongoDocuments;
using Acczite20.Data;
using MongoDB.Bson;

namespace Acczite20.Services
{
    public class HrService
    {
        private readonly SessionManager _session;
        private readonly MongoService _mongoService;

        public HrService(SessionManager session, MongoService mongoService)
        {
            _session = session;
            _mongoService = mongoService;
        }

        private IMongoDatabase GetDatabase() => _mongoService.GetDatabase();

        public async Task<List<HrAttendanceDocument>> GetAttendanceAsync()
        {
            var db = GetDatabase();
            var collection = db.GetCollection<HrAttendanceDocument>("attendances");
            
            // No organisation selected: show nothing rather than every organisation's records.
            if (!ObjectId.TryParse(_session.OrganizationObjectId, out var orgId))
                return new List<HrAttendanceDocument>();

            var filter = Builders<HrAttendanceDocument>.Filter.Eq(x => x.OrganizationAssigned, orgId);

            return await collection.Find(filter).SortByDescending(x => x.Date).Limit(500).ToListAsync();
        }

        public async Task<List<HrPayrollDocument>> GetPayrollAsync()
        {
            var db = GetDatabase();
            var collection = db.GetCollection<HrPayrollDocument>("payrolls");

            // No organisation selected: show nothing rather than every organisation's records.
            if (!ObjectId.TryParse(_session.OrganizationObjectId, out var orgId))
                return new List<HrPayrollDocument>();

            var filter = Builders<HrPayrollDocument>.Filter.Eq(x => x.OrganizationAssigned, orgId);

            return await collection.Find(filter).SortByDescending(x => x.Period).Limit(500).ToListAsync();
        }

        public async Task<List<HrEmployeeDocument>> GetEmployeesAsync()
        {
            var db = GetDatabase();
            var collection = db.GetCollection<HrEmployeeDocument>("employees");

            // No organisation selected: show nothing rather than every organisation's records.
            if (!ObjectId.TryParse(_session.OrganizationObjectId, out var orgId))
                return new List<HrEmployeeDocument>();

            var filter = Builders<HrEmployeeDocument>.Filter.Eq(x => x.OrganizationAssigned, orgId);

            return await collection.Find(filter).ToListAsync();
        }
    }
}
