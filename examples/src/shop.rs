//! The shop every example models: customers, their orders, and the stock of each SKU.

use std::fmt;

use anyhow::Result;
use sqlx::PgPool;

use pges::core::{aggregate, event::Event as _, stream};
use pges::postgres::{admin, store};

/// A customer. Where an example has a customer number, the stream is keyed by it.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "customers")]
pub enum CustomerEvent {
    /// The customer signed up.
    #[event(name = "customer.registered")]
    Registered {
        /// The customer's name.
        name: String,
        /// The customer's email address, in lower case.
        email: String,
    },
    /// The customer's email address changed.
    #[event(name = "customer.email_changed")]
    EmailChanged {
        /// The new address, in lower case.
        email: String,
    },
}

/// An order of one SKU.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "orders")]
pub enum OrderEvent {
    /// The customer placed the order.
    #[event(name = "order.placed")]
    Placed {
        /// The customer's stream.
        customer: stream::StreamId,
        /// The SKU ordered.
        sku: String,
        /// How many.
        quantity: u32,
    },
    /// The order left the warehouse.
    #[event(name = "order.shipped")]
    Shipped,
}

impl OrderEvent {
    /// An order of `quantity` of `sku` by `customer`.
    pub fn placed(customer: stream::StreamId, sku: &str, quantity: u32) -> Self {
        Self::Placed { customer, sku: sku.into(), quantity }
    }
}

/// The stock of one SKU. The stream is keyed by the SKU.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "stock")]
pub enum StockEvent {
    /// Stock arrived.
    #[event(name = "stock.received")]
    Received {
        /// How many.
        quantity: u32,
    },
    /// Stock was set aside for an order.
    #[event(name = "stock.reserved")]
    Reserved {
        /// How many.
        quantity: u32,
    },
}

/// A customer's state: its current email address.
#[derive(Debug, Default)]
pub struct Customer {
    /// The address, in lower case.
    pub email: String,
}

impl aggregate::Aggregate for Customer {
    type Event = CustomerEvent;

    fn apply(&mut self, event: &CustomerEvent) {
        match event {
            CustomerEvent::Registered { email, .. } | CustomerEvent::EmailChanged { email } => {
                self.email.clone_from(email);
            }
        }
    }
}

/// A SKU's state: how many are available.
#[derive(Debug, Default)]
pub struct Stock {
    /// Received and not reserved.
    pub available: u32,
}

impl aggregate::Aggregate for Stock {
    type Event = StockEvent;

    fn apply(&mut self, event: &StockEvent) {
        match event {
            StockEvent::Received { quantity } => self.available += quantity,
            StockEvent::Reserved { quantity } => self.available -= quantity,
        }
    }
}

/// Why a reservation is refused.
#[derive(Debug, PartialEq)]
pub struct OutOfStock {
    /// What was available.
    pub available: u32,
}

impl fmt::Display for OutOfStock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "only {} in stock", self.available)
    }
}

impl std::error::Error for OutOfStock {}

/// The reservation command's decision.
pub fn reserve(stock: &Stock, quantity: u32) -> Result<Vec<StockEvent>, OutOfStock> {
    if stock.available < quantity {
        return Err(OutOfStock { available: stock.available });
    }

    Ok(vec![StockEvent::Reserved { quantity }])
}

/// The stock stream of a SKU. Its id derives from the SKU, so each SKU has one.
pub fn sku(name: &str) -> stream::StreamRef {
    stream::StreamRef::from_key(StockEvent::CATEGORY, name)
}

/// Opens the store `shop` on `pool`, creating it with `definition` if needed, and registers its categories
/// and event types.
pub async fn open(pool: PgPool, definition: store::StoreDefinition) -> Result<store::Store> {
    let mut config = store::StoreConfig::new(pges::core::store_name!("shop"));
    config.migrate = store::AutoMigrate::CreateOrMigrate(definition);
    let store = store::Store::open(pool, config).await?;

    let admin = store.admin();
    for category in [CustomerEvent::CATEGORY, OrderEvent::CATEGORY, StockEvent::CATEGORY] {
        admin.register_category(category, admin::CategoryConfig::default()).await?;
    }
    // Creates partitions ahead of time. An application runs it on a schedule too.
    admin.maintain().await?;
    // A unit of work registers a new event type on a second connection; registering up front avoids it.
    store.register::<CustomerEvent>().await?;
    store.register::<OrderEvent>().await?;
    store.register::<StockEvent>().await?;

    Ok(store)
}
