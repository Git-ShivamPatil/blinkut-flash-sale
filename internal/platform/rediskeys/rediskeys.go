// Package rediskeys names the Redis keys that more than one service uses.
package rediskeys

// FlashProducts is the set of product ids that run behind the waiting room.
// The catalog projector maintains it from product data; the gateway reads it.
const FlashProducts = "catalog:flash_products"
