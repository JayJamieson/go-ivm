// groupby.js with the join on [customerId, [orderId, order]] tuples: db-ivm's index keeps
// tuple values under their first element instead of hashing whole rows.
import { build } from "./groupby.js"

export default build(true)
