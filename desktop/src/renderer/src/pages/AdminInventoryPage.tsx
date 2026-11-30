import { useMemo, useState, type ReactNode } from 'react'
import { useNavigate } from 'react-router-dom'
import { RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { fmt } from '../lib/format'
import { useAsync } from '../lib/useAsync'
import { Badge, Button, Card, Empty, LoadError, Loading, Notice, Tabs } from '../components/ui'

// Shapes of the MongoDB documents returned by AdminService (MongoDocuments/Admin*.cs).
interface AdminInventory {
  id: string
  productId: string
  availableStock: number
  costPrice: number
  mrp: number | null
  organizationId: string
  batch: string | null
  lastMovement: string | null
}

interface AdminProduct {
  id: string
  sku: string | null
  name: string | null
  category: string | null
  uom: string | null
  gstPercentage: number
  organizationId: string
  isActive: boolean
}

interface AdminData {
  inventory: AdminInventory[]
  products: AdminProduct[]
}

type TabId = 'stock' | 'products'

const TABS: { id: TabId; label: string }[] = [
  { id: 'stock', label: 'Stock Status' },
  { id: 'products', label: 'Product Master' }
]

function isMongoProblem(message: string): boolean {
  return /mongo/i.test(message)
}

export default function AdminInventoryPage() {
  const navigate = useNavigate()
  const [tab, setTab] = useState<TabId>('stock')

  // The WPF screen loads both lists together and either Refresh button reloads both.
  const admin = useAsync<AdminData>(async () => {
    const [inventory, products] = await Promise.all([
      rpc<AdminInventory[] | null>('AdminService', 'GetInventoryAsync'),
      rpc<AdminProduct[] | null>('AdminService', 'GetProductsAsync')
    ])
    return { inventory: inventory ?? [], products: products ?? [] }
  }, [])

  const productById = useMemo(() => {
    const map = new Map<string, AdminProduct>()
    for (const p of admin.data?.products ?? []) map.set(p.id, p)
    return map
  }, [admin.data])

  const data = admin.data
  const count = data ? (tab === 'stock' ? data.inventory.length : data.products.length) : 0

  let body: ReactNode
  if (admin.loading && !data) {
    body = <Loading label="Loading inventory…" />
  } else if (admin.error) {
    body = (
      <div style={{ padding: 18 }}>
        {isMongoProblem(admin.error) ? (
          <Notice
            tone="warn"
            action={
              <div className="row">
                <Button size="small" onClick={() => navigate('/database')}>Database settings</Button>
                <Button size="small" onClick={admin.reload}>Try again</Button>
              </div>
            }
          >
            <strong>Admin inventory needs a MongoDB connection.</strong>
            <div>
              Products and stock levels are read from the Acczite cloud database (MongoDB).
              They are not available while the connector is set up with a different database.
            </div>
            <div className="small" style={{ marginTop: 6 }}>{admin.error}</div>
          </Notice>
        ) : (
          <LoadError message={`Failed to load Admin Inventory data: ${admin.error}`} onRetry={admin.reload} />
        )}
      </div>
    )
  } else if (!data) {
    body = <Loading label="Loading inventory…" />
  } else if (tab === 'stock') {
    body = data.inventory.length === 0 ? (
      <Empty title="No stock records">No inventory has been recorded for this organization.</Empty>
    ) : (
      <div className="table-wrap" style={{ flex: 1 }}>
        <table className="table">
          <thead>
            <tr>
              <th>Product</th>
              <th>Stock Label / Batch</th>
              <th className="num">Quantity</th>
              <th className="num">Cost Price</th>
              <th style={{ width: 190 }}>Last Updated</th>
            </tr>
          </thead>
          <tbody>
            {data.inventory.map((r) => {
              const product = productById.get(r.productId)
              return (
                <tr key={r.id}>
                  <td>
                    {product?.name && <div>{product.name}</div>}
                    <div className="mono muted">{r.productId}</div>
                  </td>
                  <td>{r.batch}</td>
                  <td className="num">{fmt.num(r.availableStock)}</td>
                  <td className="num">{fmt.num(r.costPrice)}</td>
                  <td>{r.lastMovement ? fmt.dateTime(r.lastMovement) : ''}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    )
  } else {
    body = data.products.length === 0 ? (
      <Empty title="No products">No products are defined for this organization.</Empty>
    ) : (
      <div className="table-wrap" style={{ flex: 1 }}>
        <table className="table">
          <thead>
            <tr>
              <th style={{ width: 170 }}>SKU</th>
              <th>Product Name</th>
              <th>Category</th>
              <th style={{ width: 90 }}>UOM</th>
              <th className="num" style={{ width: 90 }}>GST %</th>
              <th style={{ width: 100 }}>Active</th>
            </tr>
          </thead>
          <tbody>
            {data.products.map((r) => (
              <tr key={r.id}>
                <td className="mono">{r.sku}</td>
                <td>{r.name}</td>
                <td>{r.category}</td>
                <td>{r.uom}</td>
                <td className="num">{r.gstPercentage}</td>
                <td><Badge tone={r.isActive ? 'ok' : undefined}>{r.isActive ? 'Yes' : 'No'}</Badge></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    )
  }

  return (
    <div className="page fill">
      <p className="muted">View products and inventory levels from the core system.</p>

      <div className="row between wrap">
        <Tabs tabs={TABS} value={tab} onChange={setTab} />
        <div className="row">
          {data && !admin.error && (
            <span className="muted small">{fmt.int(count)} {count === 1 ? 'record' : 'records'}</span>
          )}
          <Button busy={admin.loading} onClick={admin.reload}>
            {!admin.loading && <RefreshCw />}
            Refresh
          </Button>
        </div>
      </div>

      <Card flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
        {body}
      </Card>
    </div>
  )
}
