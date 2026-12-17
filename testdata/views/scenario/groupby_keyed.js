// Same as groupby.js but joining [customerId, [orderId, order]] tuples. db-ivm indexes tuple
// values by their first element instead of hashing the whole row.
import { build } from "./groupby.js"

export default build(true)
