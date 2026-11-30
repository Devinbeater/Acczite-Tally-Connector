using System.Linq;
using System.Xml.Linq;
using Acczite20.Models;
using Acczite20.Services.Sync;
using Xunit;

namespace Acczite.Sync.Tests;

public class TallyXmlParserTests
{
    private static readonly Guid Org = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid Company = Guid.Parse("22222222-2222-2222-2222-222222222222");
    private readonly TallyXmlParser _parser = new();

    private static XElement Sample(string file, string voucherType)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Samples", file);
        var doc = TallyValue.LoadXml(File.ReadAllText(path))!;
        return doc.Descendants("VOUCHER").First(v => (string?)v.Attribute("VCHTYPE") == voucherType);
    }

    [Fact]
    public void Real_tally_payment_debits_the_expense_and_credits_the_bank()
    {
        // DayBook-utf8.xml is a real TallyPrime export: Insurance Expense AMOUNT -12000.00
        // (ISDEEMEDPOSITIVE Yes), HDFC Current A/c AMOUNT 12000.00.
        var v = _parser.ParseVoucherEntity(Sample("DayBook-utf8.xml", "Payment"), Org, Company);

        Assert.NotNull(v);
        var expense = v!.LedgerEntries.Single(e => e.LedgerName == "Insurance Expense");
        var bank = v.LedgerEntries.Single(e => e.LedgerName == "HDFC Current A/c");
        Assert.Equal(12000m, expense.DebitAmount);
        Assert.Equal(0m, expense.CreditAmount);
        Assert.Equal(12000m, bank.CreditAmount);
        Assert.Equal(0m, bank.DebitAmount);
        Assert.Equal(12000m, v.TotalAmount);
        Assert.Equal(new DateTimeOffset(2025, 8, 2, 0, 0, 0, TimeSpan.Zero), v.VoucherDate);
        Assert.Equal("Payment", v.VoucherType.Name);
        Assert.Equal("8", v.VoucherNumber);
    }

    private const string ItemInvoice = @"
<VOUCHER REMOTEID=""abc-0001"" VCHTYPE=""Sales"">
  <MASTERID> 501</MASTERID><ALTERID> 9</ALTERID><DATE>20250331</DATE>
  <VOUCHERTYPENAME>Sales</VOUCHERTYPENAME><VOUCHERNUMBER>1</VOUCHERNUMBER>
  <PARTYLEDGERNAME>Customer A</PARTYLEDGERNAME>
  <ALLINVENTORYENTRIES.LIST>
    <STOCKITEMNAME>Widget</STOCKITEMNAME><RATE>120.00/Nos</RATE><AMOUNT>1200.00</AMOUNT>
    <ACTUALQTY> 10 Nos</ACTUALQTY><BILLEDQTY> 10 Nos</BILLEDQTY>
    <ACCOUNTINGALLOCATIONS.LIST><LEDGERNAME>Sales</LEDGERNAME><AMOUNT>1200.00</AMOUNT></ACCOUNTINGALLOCATIONS.LIST>
  </ALLINVENTORYENTRIES.LIST>
  <ALLLEDGERENTRIES.LIST><LEDGERNAME>Customer A</LEDGERNAME><AMOUNT>-1416.00</AMOUNT>
    <BILLALLOCATIONS.LIST><NAME>S-1</NAME><BILLTYPE>New Ref</BILLTYPE><AMOUNT>-1416.00</AMOUNT></BILLALLOCATIONS.LIST>
  </ALLLEDGERENTRIES.LIST>
  <ALLLEDGERENTRIES.LIST><LEDGERNAME>CGST</LEDGERNAME><AMOUNT>108.00</AMOUNT><RATEDETAILS.LIST><GSTRATE> 9</GSTRATE></RATEDETAILS.LIST></ALLLEDGERENTRIES.LIST>
  <ALLLEDGERENTRIES.LIST><LEDGERNAME>SGST</LEDGERNAME><AMOUNT>108.00</AMOUNT><RATEDETAILS.LIST><GSTRATE> 9</GSTRATE></RATEDETAILS.LIST></ALLLEDGERENTRIES.LIST>
</VOUCHER>";

    [Fact]
    public void Item_invoice_takes_the_sales_ledger_from_the_stock_line()
    {
        var v = _parser.ParseVoucherEntity(XElement.Parse(ItemInvoice), Org, Company);

        Assert.NotNull(v);
        Assert.Equal(1416m, v!.TotalAmount);
        Assert.Equal(1200m, v.LedgerEntries.Single(e => e.LedgerName == "Sales").CreditAmount);
        Assert.Equal(1416m, v.LedgerEntries.Single(e => e.LedgerName == "Customer A").DebitAmount);
        Assert.True(v.LedgerEntries.Single(e => e.LedgerName == "Customer A").IsPartyLedger);
        Assert.Equal(v.LedgerEntries.Sum(e => e.DebitAmount), v.LedgerEntries.Sum(e => e.CreditAmount));

        var item = v.InventoryAllocations.Single();
        Assert.Equal(("Widget", 10m, 120m, 1200m), (item.StockItemName, item.BilledQuantity, item.Rate, item.Amount));

        Assert.Equal(2, v.GstBreakdowns.Count);
        Assert.All(v.GstBreakdowns, g => Assert.Equal((108m, 9m), (g.TaxAmount, g.TaxRate)));
        Assert.Equal("S-1", v.BillAllocations.Single().BillName);
    }

    [Fact]
    public void Accounting_allocations_are_not_added_twice_when_the_ledger_list_already_balances()
    {
        // Same voucher as Tally would send it if ALLLEDGERENTRIES already held the sales line.
        var xml = ItemInvoice.Replace("<ALLLEDGERENTRIES.LIST><LEDGERNAME>CGST",
            "<ALLLEDGERENTRIES.LIST><LEDGERNAME>Sales</LEDGERNAME><AMOUNT>1200.00</AMOUNT></ALLLEDGERENTRIES.LIST><ALLLEDGERENTRIES.LIST><LEDGERNAME>CGST");
        var v = _parser.ParseVoucherEntity(XElement.Parse(xml), Org, Company);

        Assert.NotNull(v);
        Assert.Single(v!.LedgerEntries, e => e.LedgerName == "Sales");
        Assert.Equal(1416m, v.TotalAmount);
    }

    [Fact]
    public void Stock_journal_without_ledger_lines_is_kept()
    {
        var xml = @"<VOUCHER REMOTEID=""abc-0002"" VCHTYPE=""Stock Journal""><MASTERID>7</MASTERID><DATE>20250202</DATE>
          <ALLINVENTORYENTRIES.LIST><STOCKITEMNAME>Widget</STOCKITEMNAME><AMOUNT>200.00</AMOUNT><BILLEDQTY> 2 Nos</BILLEDQTY></ALLINVENTORYENTRIES.LIST>
          <ALLINVENTORYENTRIES.LIST><STOCKITEMNAME>Widget</STOCKITEMNAME><AMOUNT>200.00</AMOUNT><BILLEDQTY> 2 Nos</BILLEDQTY></ALLINVENTORYENTRIES.LIST>
        </VOUCHER>";
        var v = _parser.ParseVoucherEntity(XElement.Parse(xml), Org, Company);

        Assert.NotNull(v);
        Assert.Empty(v!.LedgerEntries);
        Assert.Equal(2, v.InventoryAllocations.Count); // two identical lines are two lines
    }

    [Fact]
    public void Unbalanced_voucher_is_reported_not_saved()
    {
        var xml = @"<VOUCHER REMOTEID=""abc-0003"" VCHTYPE=""Journal""><MASTERID>8</MASTERID><DATE>20250202</DATE>
          <ALLLEDGERENTRIES.LIST><LEDGERNAME>Rent</LEDGERNAME><AMOUNT>-100.00</AMOUNT></ALLLEDGERENTRIES.LIST>
          <ALLLEDGERENTRIES.LIST><LEDGERNAME>Cash</LEDGERNAME><AMOUNT>90.00</AMOUNT></ALLLEDGERENTRIES.LIST>
        </VOUCHER>";
        var v = _parser.ParseVoucherHeader(XElement.Parse(xml), Org, Company)!;
        _parser.MergeLedgerEntries(XElement.Parse(xml), v);
        Assert.NotNull(_parser.FinalizeVoucher(v, new List<LedgerEntry>()));
    }

    [Fact]
    public void Header_without_a_date_is_rejected_and_ids_are_stable()
    {
        Assert.Null(_parser.ParseVoucherHeader(XElement.Parse(@"<VOUCHER REMOTEID=""x""><MASTERID>1</MASTERID></VOUCHER>"), Org, Company));

        var v = _parser.ParseVoucherHeader(XElement.Parse(@"<VOUCHER VCHTYPE=""Receipt""><MASTERID> 44</MASTERID><DATE>20250101</DATE></VOUCHER>"), Org, Company)!;
        Assert.Equal("MID:44", v.TallyMasterId);
        Assert.Equal("Receipt", v.VoucherType.Name);
        Assert.Equal("44", TallyXmlParser.GetMasterId(XElement.Parse("<VOUCHER><MASTERID> 44</MASTERID></VOUCHER>")));
    }
}
