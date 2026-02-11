# E-Commerce Microservices Implementation Plan
**POC Project with Saga Pattern & Event-Driven Architecture**

---

## Table of Contents
1. [System Overview](#system-overview)
2. [Architecture Design](#architecture-design)
3. [Technology Stack](#technology-stack)
4. [Database Design](#database-design)
5. [Microservices Breakdown](#microservices-breakdown)
6. [Saga Flow Implementation](#saga-flow-implementation)
7. [Kafka Configuration](#kafka-configuration)
8. [API Endpoints](#api-endpoints)
9. [Implementation Steps](#implementation-steps)
10. [Configuration Templates](#configuration-templates)
11. [Testing Strategy](#testing-strategy)
12. [Future Enhancements](#future-enhancements)

---

## 1. System Overview

### Business Flow
```
User Registration → Browse Products → Add to Cart → Checkout → 
Payment → Order Confirmation → Inventory Update → Order Fulfillment
```

### Core Features (POC Scope)
- ✅ User registration and authentication
- ✅ Product catalog management
- ✅ Inventory management with stock tracking
- ✅ Order creation with distributed transaction (Saga)
- ✅ Mock payment processing
- ✅ Order status tracking
- ✅ Event-driven communication via Kafka
- ❌ Shopping cart (Future)
- ❌ Advanced search/filtering (Future)
- ❌ OJET Frontend (Future Phase)

---

## 2. Architecture Design

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     API Gateway (Optional)                   │
│                    Port: 8080 (Future)                       │
└─────────────────────────────────────────────────────────────┘
                              │
        ┌─────────────────────┼─────────────────────┐
        │                     │                     │
        ▼                     ▼                     ▼
┌──────────────┐      ┌──────────────┐     ┌──────────────┐
│User Service  │      │Order Service │     │Inventory     │
│Port: 8081    │      │Port: 8082    │     │Service       │
│              │      │(Orchestrator)│     │Port: 8083    │
└──────────────┘      └──────────────┘     └──────────────┘
        │                     │                     │
        │                     │                     │
        ▼                     ▼                     ▼
┌──────────────┐      ┌──────────────┐     ┌──────────────┐
│PostgreSQL    │      │PostgreSQL    │     │PostgreSQL    │
│(Users DB)    │      │(Orders DB)   │     │(Inventory DB)│
└──────────────┘      └──────────────┘     └──────────────┘
        │                     │                     │
        └─────────────────────┼─────────────────────┘
                              │
                              ▼
                    ┌──────────────────┐
                    │  Apache Kafka    │
                    │  Event Streaming │
                    └──────────────────┘
                              │
                              ▼
                    ┌──────────────────┐
                    │ Payment Service  │
                    │ Port: 8084       │
                    │ (Mock/Dummy)     │
                    └──────────────────┘
                              │
                              ▼
                    ┌──────────────────┐
                    │ PostgreSQL       │
                    │ (Payments DB)    │
                    └──────────────────┘
```

### Service Communication Pattern

**Synchronous (REST):**
- User authentication/registration
- Product catalog queries
- Order status checks

**Asynchronous (Kafka Events):**
- Order placement flow (Saga)
- Inventory updates
- Payment processing
- Order confirmations

---

## 3. Technology Stack

### Core Technologies

```yaml
Backend Framework:
  - Java 17 (LTS)
  - Spring Boot 3.2.x
  - Spring Cloud 2023.x

Microservices Components:
  - Spring Web (REST APIs)
  - Spring Data JPA (Database)
  - Spring Kafka (Event Streaming)
  - Spring Security (JWT Authentication)
  
Database:
  - PostgreSQL - Neon Free Tier (4 separate databases)
  - Each service gets its own Neon database instance
  - Connection strings to be provided by user
  - Flyway (Automatic schema migration on startup)

Message Broker:
  - Apache Kafka 3.6+
  - Zookeeper (or KRaft mode)

Build Tool:
  - Maven 3.9+

API Documentation:
  - SpringDoc OpenAPI 3
  - Swagger UI

Development:
  - Lombok (Reduce boilerplate)
  - MapStruct (DTO mapping)
  - ModelMapper (Alternative)

Testing:
  - JUnit 5
  - Mockito
  - TestContainers (Integration tests)
  - REST Assured (API testing)

Containerization (Optional):
  - Docker
  - Docker Compose

Frontend:
  - Oracle JET (OJET) 15+
  - Knockout.js (MVVM framework included in OJET)
  - Oracle JET Components (oj-table, oj-input-text, etc.)
  - OJET REST Data Provider for API integration
```

---

## 4. Database Design

### 4.1 User Service Database

**Database Name:** `ecommerce_users`

```sql
-- Users Table
CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    phone_number VARCHAR(20),
    status VARCHAR(20) DEFAULT 'ACTIVE', -- ACTIVE, INACTIVE, BLOCKED
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- User Addresses Table
CREATE TABLE user_addresses (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    address_type VARCHAR(20), -- HOME, WORK, BILLING, SHIPPING
    street_address VARCHAR(255) NOT NULL,
    city VARCHAR(100) NOT NULL,
    state VARCHAR(100),
    country VARCHAR(100) NOT NULL,
    postal_code VARCHAR(20),
    is_default BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes
CREATE INDEX idx_users_email ON users(email);
CREATE INDEX idx_users_username ON users(username);
CREATE INDEX idx_user_addresses_user_id ON user_addresses(user_id);
```

### 4.2 Inventory Service Database

**Database Name:** `ecommerce_inventory`

```sql
-- Products Table
CREATE TABLE products (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sku VARCHAR(100) UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    category VARCHAR(100),
    price DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(20) DEFAULT 'ACTIVE', -- ACTIVE, DISCONTINUED, OUT_OF_STOCK
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Inventory Table
CREATE TABLE inventory (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id UUID NOT NULL REFERENCES products(id) ON DELETE CASCADE,
    warehouse_location VARCHAR(100),
    available_quantity INT NOT NULL DEFAULT 0,
    reserved_quantity INT NOT NULL DEFAULT 0, -- Reserved for pending orders
    total_quantity INT NOT NULL DEFAULT 0,
    reorder_level INT DEFAULT 10,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(product_id, warehouse_location)
);

-- Inventory Reservations Table (for Saga pattern)
CREATE TABLE inventory_reservations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL,
    product_id UUID NOT NULL REFERENCES products(id),
    quantity INT NOT NULL,
    status VARCHAR(20) DEFAULT 'RESERVED', -- RESERVED, CONFIRMED, RELEASED
    reservation_expiry TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes
CREATE INDEX idx_products_sku ON products(sku);
CREATE INDEX idx_products_category ON products(category);
CREATE INDEX idx_inventory_product_id ON inventory(product_id);
CREATE INDEX idx_inventory_reservations_order_id ON inventory_reservations(order_id);
CREATE INDEX idx_inventory_reservations_status ON inventory_reservations(status);
```

### 4.3 Order Service Database

**Database Name:** `ecommerce_orders`

```sql
-- Orders Table
CREATE TABLE orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_number VARCHAR(50) UNIQUE NOT NULL,
    user_id UUID NOT NULL, -- Reference to User Service
    total_amount DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(30) DEFAULT 'PENDING',
    -- Status: PENDING, PAYMENT_PENDING, PAYMENT_COMPLETED, CONFIRMED, 
    --         SHIPPED, DELIVERED, CANCELLED, FAILED
    shipping_address_id UUID, -- Reference to User Service address
    saga_id UUID, -- Track saga execution
    saga_status VARCHAR(30), -- IN_PROGRESS, COMPLETED, COMPENSATING, FAILED
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Order Items Table
CREATE TABLE order_items (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id UUID NOT NULL, -- Reference to Inventory Service
    product_name VARCHAR(255) NOT NULL, -- Snapshot at order time
    quantity INT NOT NULL,
    unit_price DECIMAL(10, 2) NOT NULL,
    total_price DECIMAL(10, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Saga State Management Table
CREATE TABLE saga_state (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    saga_id UUID UNIQUE NOT NULL,
    order_id UUID NOT NULL REFERENCES orders(id),
    current_step VARCHAR(50),
    status VARCHAR(30), -- IN_PROGRESS, COMPLETED, COMPENSATING, FAILED
    compensation_data JSONB, -- Stores data needed for rollback
    error_message TEXT,
    started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Order Events Table (Event Sourcing)
CREATE TABLE order_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(id),
    event_type VARCHAR(50) NOT NULL,
    event_data JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes
CREATE INDEX idx_orders_user_id ON orders(user_id);
CREATE INDEX idx_orders_order_number ON orders(order_number);
CREATE INDEX idx_orders_status ON orders(status);
CREATE INDEX idx_orders_saga_id ON orders(saga_id);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);
CREATE INDEX idx_saga_state_saga_id ON saga_state(saga_id);
CREATE INDEX idx_order_events_order_id ON order_events(order_id);
```

### 4.4 Payment Service Database

**Database Name:** `ecommerce_payments`

```sql
-- Payments Table
CREATE TABLE payments (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_reference VARCHAR(100) UNIQUE NOT NULL,
    order_id UUID NOT NULL, -- Reference to Order Service
    user_id UUID NOT NULL, -- Reference to User Service
    amount DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    payment_method VARCHAR(50), -- CREDIT_CARD, DEBIT_CARD, UPI, WALLET
    status VARCHAR(30) DEFAULT 'INITIATED',
    -- Status: INITIATED, PROCESSING, COMPLETED, FAILED, REFUNDED
    transaction_id VARCHAR(100), -- Mock transaction ID
    failure_reason TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Refunds Table
CREATE TABLE refunds (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id UUID NOT NULL REFERENCES payments(id),
    refund_reference VARCHAR(100) UNIQUE NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    reason TEXT,
    status VARCHAR(30) DEFAULT 'INITIATED', -- INITIATED, PROCESSING, COMPLETED, FAILED
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes
CREATE INDEX idx_payments_order_id ON payments(order_id);
CREATE INDEX idx_payments_user_id ON payments(user_id);
CREATE INDEX idx_payments_status ON payments(status);
CREATE INDEX idx_refunds_payment_id ON refunds(payment_id);
```

---

## 5. Microservices Breakdown

### 5.1 User Service

**Responsibility:** User management and authentication

**Port:** 8081

**Key Features:**
- User registration
- JWT-based authentication
- User profile management
- Address management

**Dependencies:**
- PostgreSQL (ecommerce_users)
- Spring Security + JWT

**REST Endpoints:**
```
POST   /api/users/register
POST   /api/users/login
GET    /api/users/profile
PUT    /api/users/profile
POST   /api/users/addresses
GET    /api/users/addresses
PUT    /api/users/addresses/{id}
DELETE /api/users/addresses/{id}
```

**No Kafka** (this service doesn't participate in sagas)

---

### 5.2 Inventory Service

**Responsibility:** Product catalog and inventory management

**Port:** 8083

**Key Features:**
- Product CRUD operations
- Inventory tracking
- Stock reservation (for saga)
- Stock release (compensation)

**Dependencies:**
- PostgreSQL (ecommerce_inventory)
- Kafka Consumer (inventory commands)
- Kafka Producer (inventory events)

**REST Endpoints:**
```
POST   /api/products
GET    /api/products
GET    /api/products/{id}
PUT    /api/products/{id}
DELETE /api/products/{id}
GET    /api/products/{id}/inventory
PUT    /api/products/{id}/inventory (update stock)
```

**Kafka Topics:**
- **Consumes:** `inventory-reserve-command`, `inventory-confirm-command`, `inventory-release-command`
- **Produces:** `inventory-reserved-event`, `inventory-confirmed-event`, `inventory-released-event`

**Saga Participation:**
```java
// Step 1: Reserve inventory (Saga Step)
public void reserveInventory(OrderCreatedEvent event) {
    // Lock stock for order
    // Publish: inventory-reserved-event or inventory-reservation-failed-event
}

// Step 2: Confirm reservation (Saga Step)
public void confirmReservation(PaymentCompletedEvent event) {
    // Convert reservation to permanent deduction
    // Publish: inventory-confirmed-event
}

// Compensation: Release reservation
public void releaseReservation(OrderFailedEvent event) {
    // Rollback stock reservation
    // Publish: inventory-released-event
}
```

---

### 5.3 Order Service (Saga Orchestrator)

**Responsibility:** Order management and saga orchestration

**Port:** 8082

**Key Features:**
- Order creation
- Saga orchestration
- Order status tracking
- Event sourcing

**Dependencies:**
- PostgreSQL (ecommerce_orders)
- Kafka Producer (commands to other services)
- Kafka Consumer (events from other services)

**REST Endpoints:**
```
POST   /api/orders (Create order - initiates saga)
GET    /api/orders/{id}
GET    /api/orders/user/{userId}
PUT    /api/orders/{id}/cancel
GET    /api/orders/{id}/status
```

**Kafka Topics:**
- **Produces:** 
  - `order-created-event`
  - `inventory-reserve-command`
  - `payment-process-command`
  - `inventory-confirm-command`
  - `order-confirmed-event`
  - `order-failed-event`
  
- **Consumes:**
  - `inventory-reserved-event`
  - `inventory-reservation-failed-event`
  - `payment-completed-event`
  - `payment-failed-event`
  - `inventory-confirmed-event`

**Saga Orchestration Logic:**
```java
@Service
public class OrderSagaOrchestrator {
    
    // Main saga execution
    public void executeOrderSaga(CreateOrderRequest request) {
        
        // Step 1: Create pending order
        Order order = createPendingOrder(request);
        
        // Step 2: Send inventory reservation command
        publishInventoryReserveCommand(order);
        
        // Wait for inventory-reserved-event (async)
    }
    
    // Event handler
    @KafkaListener(topics = "inventory-reserved-event")
    public void onInventoryReserved(InventoryReservedEvent event) {
        
        // Step 3: Send payment processing command
        publishPaymentProcessCommand(event.getOrderId());
        
        // Wait for payment-completed-event (async)
    }
    
    @KafkaListener(topics = "payment-completed-event")
    public void onPaymentCompleted(PaymentCompletedEvent event) {
        
        // Step 4: Send inventory confirmation command
        publishInventoryConfirmCommand(event.getOrderId());
        
        // Wait for inventory-confirmed-event (async)
    }
    
    @KafkaListener(topics = "inventory-confirmed-event")
    public void onInventoryConfirmed(InventoryConfirmedEvent event) {
        
        // Step 5: Mark order as confirmed
        confirmOrder(event.getOrderId());
        publishOrderConfirmedEvent(event.getOrderId());
    }
    
    // Compensation handlers
    @KafkaListener(topics = "inventory-reservation-failed-event")
    public void onInventoryReservationFailed(InventoryReservationFailedEvent event) {
        
        // Compensation: Mark order as failed
        failOrder(event.getOrderId(), "Insufficient inventory");
        publishOrderFailedEvent(event.getOrderId());
    }
    
    @KafkaListener(topics = "payment-failed-event")
    public void onPaymentFailed(PaymentFailedEvent event) {
        
        // Compensation: Release inventory reservation
        publishInventoryReleaseCommand(event.getOrderId());
        
        // Mark order as failed
        failOrder(event.getOrderId(), "Payment failed");
        publishOrderFailedEvent(event.getOrderId());
    }
}
```

---

### 5.4 Payment Service (Mock)

**Responsibility:** Payment processing (dummy implementation)

**Port:** 8084

**Key Features:**
- Mock payment processing
- Random success/failure (for testing saga compensation)
- Payment status tracking
- Refund processing (compensation)

**Dependencies:**
- PostgreSQL (ecommerce_payments)
- Kafka Consumer (payment commands)
- Kafka Producer (payment events)

**REST Endpoints:**
```
GET    /api/payments/{orderId}
POST   /api/payments/{paymentId}/refund (manual refund)
```

**Kafka Topics:**
- **Consumes:** `payment-process-command`, `payment-refund-command`
- **Produces:** `payment-completed-event`, `payment-failed-event`, `payment-refunded-event`

**Mock Implementation:**
```java
@Service
public class MockPaymentService {
    
    @KafkaListener(topics = "payment-process-command")
    public void processPayment(PaymentProcessCommand command) {
        
        // Mock logic: 80% success, 20% failure (for testing)
        boolean success = Math.random() < 0.8;
        
        if (success) {
            // Create payment record
            Payment payment = createPayment(command);
            payment.setStatus("COMPLETED");
            payment.setTransactionId("MOCK_TXN_" + UUID.randomUUID());
            paymentRepository.save(payment);
            
            // Publish success event
            publishPaymentCompletedEvent(payment);
            
        } else {
            // Create failed payment record
            Payment payment = createPayment(command);
            payment.setStatus("FAILED");
            payment.setFailureReason("Insufficient funds (MOCK)");
            paymentRepository.save(payment);
            
            // Publish failure event
            publishPaymentFailedEvent(payment);
        }
    }
    
    @KafkaListener(topics = "payment-refund-command")
    public void processRefund(PaymentRefundCommand command) {
        
        // Mock refund processing
        Payment payment = paymentRepository.findByOrderId(command.getOrderId());
        
        Refund refund = new Refund();
        refund.setPaymentId(payment.getId());
        refund.setAmount(payment.getAmount());
        refund.setStatus("COMPLETED");
        refundRepository.save(refund);
        
        // Update payment status
        payment.setStatus("REFUNDED");
        paymentRepository.save(payment);
        
        // Publish refund event
        publishPaymentRefundedEvent(refund);
    }
}
```

---

## 6. Saga Flow Implementation

### Complete Order Placement Saga

**Scenario:** User places an order for 2 products

```
┌──────────────────────────────────────────────────────────────┐
│                    HAPPY PATH FLOW                            │
└──────────────────────────────────────────────────────────────┘

1. USER REQUEST
   POST /api/orders
   Body: {
     userId: "user-123",
     items: [
       {productId: "prod-1", quantity: 2},
       {productId: "prod-2", quantity: 1}
     ]
   }

2. ORDER SERVICE (Orchestrator)
   → Creates order (status: PENDING)
   → Publishes: inventory-reserve-command

3. INVENTORY SERVICE
   → Receives: inventory-reserve-command
   → Checks stock availability
   → Reserves stock (reserved_quantity += order quantity)
   → Publishes: inventory-reserved-event

4. ORDER SERVICE
   → Receives: inventory-reserved-event
   → Updates order (status: INVENTORY_RESERVED)
   → Publishes: payment-process-command

5. PAYMENT SERVICE
   → Receives: payment-process-command
   → Processes payment (MOCK: 80% success)
   → Creates payment record
   → Publishes: payment-completed-event

6. ORDER SERVICE
   → Receives: payment-completed-event
   → Updates order (status: PAYMENT_COMPLETED)
   → Publishes: inventory-confirm-command

7. INVENTORY SERVICE
   → Receives: inventory-confirm-command
   → Confirms reservation (available_quantity -= quantity)
   → Publishes: inventory-confirmed-event

8. ORDER SERVICE
   → Receives: inventory-confirmed-event
   → Updates order (status: CONFIRMED)
   → Publishes: order-confirmed-event

9. SAGA COMPLETE
   Final Order Status: CONFIRMED

┌──────────────────────────────────────────────────────────────┐
│              COMPENSATION FLOW (Payment Fails)                │
└──────────────────────────────────────────────────────────────┘

Steps 1-3: Same as above

4. ORDER SERVICE
   → Receives: inventory-reserved-event
   → Updates order (status: INVENTORY_RESERVED)
   → Publishes: payment-process-command

5. PAYMENT SERVICE
   → Receives: payment-process-command
   → Processes payment (MOCK: 20% failure)
   → Creates payment record (status: FAILED)
   → Publishes: payment-failed-event

6. ORDER SERVICE (COMPENSATION)
   → Receives: payment-failed-event
   → Updates order (status: PAYMENT_FAILED)
   → Publishes: inventory-release-command (COMPENSATION)

7. INVENTORY SERVICE (COMPENSATION)
   → Receives: inventory-release-command
   → Releases reservation (reserved_quantity -= quantity)
   → Publishes: inventory-released-event

8. ORDER SERVICE
   → Receives: inventory-released-event
   → Updates order (status: FAILED)
   → Publishes: order-failed-event

9. SAGA COMPLETE
   Final Order Status: FAILED (with reason: "Payment failed")
```

---

## 7. Kafka Configuration

### Kafka Topics Structure

```yaml
# Order Flow Topics
order-created-event:
  partitions: 3
  replication-factor: 1
  description: "Published when order is created"

order-confirmed-event:
  partitions: 3
  replication-factor: 1
  description: "Published when order is successfully confirmed"

order-failed-event:
  partitions: 3
  replication-factor: 1
  description: "Published when order fails"

# Inventory Topics
inventory-reserve-command:
  partitions: 3
  replication-factor: 1
  description: "Command to reserve inventory"

inventory-reserved-event:
  partitions: 3
  replication-factor: 1
  description: "Published when inventory is successfully reserved"

inventory-reservation-failed-event:
  partitions: 3
  replication-factor: 1
  description: "Published when inventory reservation fails"

inventory-confirm-command:
  partitions: 3
  replication-factor: 1
  description: "Command to confirm inventory reservation"

inventory-confirmed-event:
  partitions: 3
  replication-factor: 1
  description: "Published when inventory is confirmed"

inventory-release-command:
  partitions: 3
  replication-factor: 1
  description: "Command to release inventory (compensation)"

inventory-released-event:
  partitions: 3
  replication-factor: 1
  description: "Published when inventory is released"

# Payment Topics
payment-process-command:
  partitions: 3
  replication-factor: 1
  description: "Command to process payment"

payment-completed-event:
  partitions: 3
  replication-factor: 1
  description: "Published when payment is successful"

payment-failed-event:
  partitions: 3
  replication-factor: 1
  description: "Published when payment fails"

payment-refund-command:
  partitions: 3
  replication-factor: 1
  description: "Command to refund payment (compensation)"

payment-refunded-event:
  partitions: 3
  replication-factor: 1
  description: "Published when refund is processed"
```

### Kafka Setup (Docker Compose)

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

---

## 8. API Endpoints

### 8.1 User Service APIs

**Base URL:** `http://localhost:8081`

```http
### 1. Register User
POST /api/users/register
Content-Type: application/json

{
  "username": "john_doe",
  "email": "john@example.com",
  "password": "Password123!",
  "firstName": "John",
  "lastName": "Doe",
  "phoneNumber": "+1234567890"
}

Response 201:
{
  "id": "uuid",
  "username": "john_doe",
  "email": "john@example.com",
  "firstName": "John",
  "lastName": "Doe",
  "status": "ACTIVE",
  "createdAt": "2024-02-11T10:00:00"
}

### 2. Login User
POST /api/users/login
Content-Type: application/json

{
  "username": "john_doe",
  "password": "Password123!"
}

Response 200:
{
  "token": "eyJhbGciOiJIUzI1NiIs...",
  "type": "Bearer",
  "userId": "uuid",
  "username": "john_doe",
  "expiresIn": 86400
}

### 3. Get User Profile (Protected)
GET /api/users/profile
Authorization: Bearer {token}

Response 200:
{
  "id": "uuid",
  "username": "john_doe",
  "email": "john@example.com",
  "firstName": "John",
  "lastName": "Doe",
  "phoneNumber": "+1234567890",
  "status": "ACTIVE"
}

### 4. Add Address
POST /api/users/addresses
Authorization: Bearer {token}
Content-Type: application/json

{
  "addressType": "SHIPPING",
  "streetAddress": "123 Main St",
  "city": "New York",
  "state": "NY",
  "country": "USA",
  "postalCode": "10001",
  "isDefault": true
}

Response 201:
{
  "id": "uuid",
  "userId": "uuid",
  "addressType": "SHIPPING",
  "streetAddress": "123 Main St",
  "city": "New York",
  "state": "NY",
  "country": "USA",
  "postalCode": "10001",
  "isDefault": true
}
```

### 8.2 Inventory Service APIs

**Base URL:** `http://localhost:8083`

```http
### 1. Create Product
POST /api/products
Content-Type: application/json

{
  "sku": "LAPTOP-001",
  "name": "Dell XPS 15 Laptop",
  "description": "15-inch laptop with Intel i7 processor",
  "category": "Electronics",
  "price": 1299.99,
  "currency": "USD"
}

Response 201:
{
  "id": "uuid",
  "sku": "LAPTOP-001",
  "name": "Dell XPS 15 Laptop",
  "description": "15-inch laptop with Intel i7 processor",
  "category": "Electronics",
  "price": 1299.99,
  "currency": "USD",
  "status": "ACTIVE",
  "createdAt": "2024-02-11T10:00:00"
}

### 2. Get All Products
GET /api/products?category=Electronics&page=0&size=10

Response 200:
{
  "content": [
    {
      "id": "uuid",
      "sku": "LAPTOP-001",
      "name": "Dell XPS 15 Laptop",
      "price": 1299.99,
      "status": "ACTIVE"
    }
  ],
  "totalElements": 50,
  "totalPages": 5,
  "currentPage": 0
}

### 3. Get Product by ID
GET /api/products/{id}

Response 200:
{
  "id": "uuid",
  "sku": "LAPTOP-001",
  "name": "Dell XPS 15 Laptop",
  "description": "15-inch laptop with Intel i7 processor",
  "category": "Electronics",
  "price": 1299.99,
  "currency": "USD",
  "status": "ACTIVE",
  "inventory": {
    "availableQuantity": 45,
    "reservedQuantity": 5,
    "totalQuantity": 50
  }
}

### 4. Update Inventory
PUT /api/products/{id}/inventory
Content-Type: application/json

{
  "availableQuantity": 100,
  "warehouseLocation": "WH-NY-01"
}

Response 200:
{
  "productId": "uuid",
  "availableQuantity": 100,
  "reservedQuantity": 0,
  "totalQuantity": 100,
  "warehouseLocation": "WH-NY-01",
  "updatedAt": "2024-02-11T10:00:00"
}

### 5. Check Product Availability
GET /api/products/{id}/inventory

Response 200:
{
  "productId": "uuid",
  "productName": "Dell XPS 15 Laptop",
  "availableQuantity": 45,
  "reservedQuantity": 5,
  "totalQuantity": 50,
  "status": "IN_STOCK"
}
```

### 8.3 Order Service APIs (Main Saga Trigger)

**Base URL:** `http://localhost:8082`

```http
### 1. Create Order (Initiates Saga)
POST /api/orders
Authorization: Bearer {token}
Content-Type: application/json

{
  "userId": "uuid",
  "items": [
    {
      "productId": "uuid",
      "quantity": 2
    },
    {
      "productId": "uuid",
      "quantity": 1
    }
  ],
  "shippingAddressId": "uuid"
}

Response 202 (Accepted):
{
  "orderId": "uuid",
  "orderNumber": "ORD-20240211-001",
  "userId": "uuid",
  "status": "PENDING",
  "totalAmount": 2599.98,
  "currency": "USD",
  "sagaId": "uuid",
  "sagaStatus": "IN_PROGRESS",
  "createdAt": "2024-02-11T10:00:00",
  "message": "Order is being processed"
}

### 2. Get Order Status
GET /api/orders/{orderId}
Authorization: Bearer {token}

Response 200:
{
  "id": "uuid",
  "orderNumber": "ORD-20240211-001",
  "userId": "uuid",
  "status": "CONFIRMED", // or PENDING, PAYMENT_COMPLETED, FAILED
  "totalAmount": 2599.98,
  "currency": "USD",
  "items": [
    {
      "productId": "uuid",
      "productName": "Dell XPS 15 Laptop",
      "quantity": 2,
      "unitPrice": 1299.99,
      "totalPrice": 2599.98
    }
  ],
  "sagaId": "uuid",
  "sagaStatus": "COMPLETED", // or IN_PROGRESS, COMPENSATING, FAILED
  "createdAt": "2024-02-11T10:00:00",
  "updatedAt": "2024-02-11T10:05:00"
}

### 3. Get User Orders
GET /api/orders/user/{userId}?page=0&size=10
Authorization: Bearer {token}

Response 200:
{
  "content": [
    {
      "id": "uuid",
      "orderNumber": "ORD-20240211-001",
      "status": "CONFIRMED",
      "totalAmount": 2599.98,
      "itemCount": 2,
      "createdAt": "2024-02-11T10:00:00"
    }
  ],
  "totalElements": 5,
  "totalPages": 1
}

### 4. Cancel Order (Initiates Compensation)
PUT /api/orders/{orderId}/cancel
Authorization: Bearer {token}

Response 200:
{
  "orderId": "uuid",
  "status": "CANCELLED",
  "refundStatus": "INITIATED",
  "message": "Order cancellation initiated"
}

### 5. Get Order Events (Event Sourcing)
GET /api/orders/{orderId}/events
Authorization: Bearer {token}

Response 200:
[
  {
    "eventType": "ORDER_CREATED",
    "eventData": {...},
    "timestamp": "2024-02-11T10:00:00"
  },
  {
    "eventType": "INVENTORY_RESERVED",
    "eventData": {...},
    "timestamp": "2024-02-11T10:00:05"
  },
  {
    "eventType": "PAYMENT_COMPLETED",
    "eventData": {...},
    "timestamp": "2024-02-11T10:00:10"
  },
  {
    "eventType": "ORDER_CONFIRMED",
    "eventData": {...},
    "timestamp": "2024-02-11T10:00:15"
  }
]
```

### 8.4 Payment Service APIs

**Base URL:** `http://localhost:8084`

```http
### 1. Get Payment Status
GET /api/payments/{orderId}

Response 200:
{
  "id": "uuid",
  "paymentReference": "PAY-20240211-001",
  "orderId": "uuid",
  "userId": "uuid",
  "amount": 2599.98,
  "currency": "USD",
  "paymentMethod": "CREDIT_CARD",
  "status": "COMPLETED", // or INITIATED, FAILED, REFUNDED
  "transactionId": "MOCK_TXN_uuid",
  "createdAt": "2024-02-11T10:00:10",
  "updatedAt": "2024-02-11T10:00:12"
}

### 2. Initiate Manual Refund
POST /api/payments/{paymentId}/refund
Content-Type: application/json

{
  "reason": "Customer requested cancellation"
}

Response 200:
{
  "refundId": "uuid",
  "paymentId": "uuid",
  "amount": 2599.98,
  "status": "COMPLETED",
  "reason": "Customer requested cancellation",
  "createdAt": "2024-02-11T10:30:00"
}
```

---

## 9. Implementation Steps

### Phase 0: Neon PostgreSQL Database Setup (Day 1 - 30 minutes)

**Prerequisites:** Create a free Neon account at https://neon.tech

#### Step 0.1: Create Four Neon Databases

1. **Login to Neon Console** → https://console.neon.tech

2. **Create Database #1 - User Service**
   - Click "New Project"
   - Project name: `ecommerce-user-service`
   - Database name: `ecommerce_users`
   - Region: Choose closest to you
   - Click "Create Project"
   - Copy the connection string (looks like: `postgresql://user:pass@host/ecommerce_users?sslmode=require`)

3. **Create Database #2 - Inventory Service**
   - Repeat for `ecommerce-inventory-service`
   - Database name: `ecommerce_inventory`

4. **Create Database #3 - Order Service**
   - Repeat for `ecommerce-order-service`
   - Database name: `ecommerce_orders`

5. **Create Database #4 - Payment Service**
   - Repeat for `ecommerce-payment-service`
   - Database name: `ecommerce_payments`

#### Step 0.2: Save Connection Strings

Create a `.env` file in your project root:

```bash
# Neon PostgreSQL Connection Strings (PROVIDE YOUR ACTUAL URLS)
USER_DB_URL=postgresql://[user]:[password]@[host]/ecommerce_users?sslmode=require
INVENTORY_DB_URL=postgresql://[user]:[password]@[host]/ecommerce_inventory?sslmode=require
ORDER_DB_URL=postgresql://[user]:[password]@[host]/ecommerce_orders?sslmode=require
PAYMENT_DB_URL=postgresql://[user]:[password]@[host]/ecommerce_payments?sslmode=require

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# JWT Secret
JWT_SECRET=your-secret-key-at-least-256-bits-long-for-production-use

# Payment Mock
PAYMENT_MOCK_SUCCESS_RATE=0.8
```

**Important Notes:**
- ✅ Neon handles SSL automatically (`?sslmode=require`)
- ✅ No need to install PostgreSQL locally
- ✅ Free tier: 0.5 GB per database (enough for POC)
- ✅ Always-on serverless (no need to start/stop)
- ✅ Flyway migrations will auto-create tables on first service startup

---

### Phase 1: Project Setup (Day 1-2)

#### Step 1.1: Create Parent Maven Project

```bash
mkdir ecommerce-microservices
cd ecommerce-microservices
```

**pom.xml (Parent)**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.ecommerce</groupId>
    <artifactId>ecommerce-microservices</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>pom</packaging>

    <modules>
        <module>user-service</module>
        <module>inventory-service</module>
        <module>order-service</module>
        <module>payment-service</module>
        <module>common-library</module>
    </modules>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.2</version>
        <relativePath/>
    </parent>

    <properties>
        <java.version>17</java.version>
        <spring-cloud.version>2023.0.0</spring-cloud.version>
        <lombok.version>1.18.30</lombok.version>
        <mapstruct.version>1.5.5.Final</mapstruct.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>org.springframework.cloud</groupId>
                <artifactId>spring-cloud-dependencies</artifactId>
                <version>${spring-cloud.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

#### Step 1.2: Create Common Library Module

Create `common-library/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>com.ecommerce</groupId>
        <artifactId>ecommerce-microservices</artifactId>
        <version>1.0.0-SNAPSHOT</version>
    </parent>

    <artifactId>common-library</artifactId>
    <packaging>jar</packaging>

    <dependencies>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>
    </dependencies>
</project>
```

**Common Event Classes:**

```java
// common-library/src/main/java/com/ecommerce/common/events/

package com.ecommerce.common.events;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderCreatedEvent {
    private UUID orderId;
    private UUID userId;
    private UUID sagaId;
    private List<OrderItem> items;
    private BigDecimal totalAmount;
    private LocalDateTime createdAt;
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItem {
        private UUID productId;
        private Integer quantity;
        private BigDecimal unitPrice;
    }
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryReservedEvent {
    private UUID orderId;
    private UUID sagaId;
    private LocalDateTime reservedAt;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryReservationFailedEvent {
    private UUID orderId;
    private UUID sagaId;
    private String reason;
    private LocalDateTime failedAt;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentCompletedEvent {
    private UUID paymentId;
    private UUID orderId;
    private UUID sagaId;
    private BigDecimal amount;
    private String transactionId;
    private LocalDateTime completedAt;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentFailedEvent {
    private UUID orderId;
    private UUID sagaId;
    private String reason;
    private LocalDateTime failedAt;
}

// Add more event classes as needed...
```

#### Step 1.3: Create Service Skeletons

For each service (user-service, inventory-service, order-service, payment-service):

```bash
cd ecommerce-microservices
spring init --dependencies=web,data-jpa,postgresql,lombok,kafka \
             --type=maven-project \
             --java-version=17 \
             --group-id=com.ecommerce \
             --artifact-id=user-service \
             --name=UserService \
             user-service
```

Repeat for other services.

#### Step 1.4: Database Configuration

**User Service - application.yml**

```yaml
server:
  port: 8081

spring:
  application:
    name: user-service
  
  datasource:
    url: ${USER_DB_URL}
    driver-class-name: org.postgresql.Driver
  
  jpa:
    hibernate:
      ddl-auto: validate # Use Flyway for migrations
    show-sql: true
    properties:
      hibernate:
        format_sql: true
        dialect: org.hibernate.dialect.PostgreSQLDialect
  
  flyway:
    enabled: true
    baseline-on-migrate: true

jwt:
  secret: ${JWT_SECRET:your-secret-key-min-256-bits-long}
  expiration: 86400000 # 24 hours

logging:
  level:
    com.ecommerce: DEBUG
```

**Inventory Service - application.yml**

```yaml
server:
  port: 8083

spring:
  application:
    name: inventory-service
  
  datasource:
    url: ${INVENTORY_DB_URL}
    driver-class-name: org.postgresql.Driver
  
  jpa:
    hibernate:
      ddl-auto: validate
    show-sql: true
  
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    consumer:
      group-id: inventory-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: com.ecommerce.common.events
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer

logging:
  level:
    com.ecommerce: DEBUG
```

**Order Service - application.yml**

```yaml
server:
  port: 8082

spring:
  application:
    name: order-service
  
  datasource:
    url: ${ORDER_DB_URL}
    driver-class-name: org.postgresql.Driver
  
  jpa:
    hibernate:
      ddl-auto: validate
    show-sql: true
  
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    consumer:
      group-id: order-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: com.ecommerce.common.events
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer

logging:
  level:
    com.ecommerce: DEBUG
```

**Payment Service - application.yml**

```yaml
server:
  port: 8084

spring:
  application:
    name: payment-service
  
  datasource:
    url: ${PAYMENT_DB_URL}
    driver-class-name: org.postgresql.Driver
  
  jpa:
    hibernate:
      ddl-auto: validate
    show-sql: true
  
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    consumer:
      group-id: payment-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: com.ecommerce.common.events
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer

payment:
  mock:
    success-rate: 0.8 # 80% success rate for testing

logging:
  level:
    com.ecommerce: DEBUG
```

---

### Phase 2: Database Setup (Day 3)

#### Step 2.1: Create Flyway Migrations

**User Service - V1__Create_users_tables.sql**

```sql
-- Location: user-service/src/main/resources/db/migration/

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    phone_number VARCHAR(20),
    status VARCHAR(20) DEFAULT 'ACTIVE',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE user_addresses (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    address_type VARCHAR(20),
    street_address VARCHAR(255) NOT NULL,
    city VARCHAR(100) NOT NULL,
    state VARCHAR(100),
    country VARCHAR(100) NOT NULL,
    postal_code VARCHAR(20),
    is_default BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_users_email ON users(email);
CREATE INDEX idx_users_username ON users(username);
CREATE INDEX idx_user_addresses_user_id ON user_addresses(user_id);
```

**Inventory Service - V1__Create_inventory_tables.sql**

```sql
-- Location: inventory-service/src/main/resources/db/migration/

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE products (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    sku VARCHAR(100) UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    category VARCHAR(100),
    price DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(20) DEFAULT 'ACTIVE',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE inventory (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    product_id UUID NOT NULL REFERENCES products(id) ON DELETE CASCADE,
    warehouse_location VARCHAR(100),
    available_quantity INT NOT NULL DEFAULT 0,
    reserved_quantity INT NOT NULL DEFAULT 0,
    total_quantity INT NOT NULL DEFAULT 0,
    reorder_level INT DEFAULT 10,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(product_id, warehouse_location)
);

CREATE TABLE inventory_reservations (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id UUID NOT NULL,
    product_id UUID NOT NULL REFERENCES products(id),
    quantity INT NOT NULL,
    status VARCHAR(20) DEFAULT 'RESERVED',
    reservation_expiry TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_products_sku ON products(sku);
CREATE INDEX idx_products_category ON products(category);
CREATE INDEX idx_inventory_product_id ON inventory(product_id);
CREATE INDEX idx_inventory_reservations_order_id ON inventory_reservations(order_id);
```

**Order Service - V1__Create_orders_tables.sql**

```sql
-- Location: order-service/src/main/resources/db/migration/

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE orders (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_number VARCHAR(50) UNIQUE NOT NULL,
    user_id UUID NOT NULL,
    total_amount DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(30) DEFAULT 'PENDING',
    shipping_address_id UUID,
    saga_id UUID,
    saga_status VARCHAR(30),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE order_items (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id UUID NOT NULL,
    product_name VARCHAR(255) NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(10, 2) NOT NULL,
    total_price DECIMAL(10, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE saga_state (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    saga_id UUID UNIQUE NOT NULL,
    order_id UUID NOT NULL REFERENCES orders(id),
    current_step VARCHAR(50),
    status VARCHAR(30),
    compensation_data JSONB,
    error_message TEXT,
    started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE order_events (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id UUID NOT NULL REFERENCES orders(id),
    event_type VARCHAR(50) NOT NULL,
    event_data JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_orders_user_id ON orders(user_id);
CREATE INDEX idx_orders_order_number ON orders(order_number);
CREATE INDEX idx_orders_status ON orders(status);
CREATE INDEX idx_orders_saga_id ON orders(saga_id);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);
CREATE INDEX idx_saga_state_saga_id ON saga_state(saga_id);
CREATE INDEX idx_order_events_order_id ON order_events(order_id);
```

**Payment Service - V1__Create_payments_tables.sql**

```sql
-- Location: payment-service/src/main/resources/db/migration/

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE payments (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    payment_reference VARCHAR(100) UNIQUE NOT NULL,
    order_id UUID NOT NULL,
    user_id UUID NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    payment_method VARCHAR(50),
    status VARCHAR(30) DEFAULT 'INITIATED',
    transaction_id VARCHAR(100),
    failure_reason TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE refunds (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    payment_id UUID NOT NULL REFERENCES payments(id),
    refund_reference VARCHAR(100) UNIQUE NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    reason TEXT,
    status VARCHAR(30) DEFAULT 'INITIATED',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_payments_order_id ON payments(order_id);
CREATE INDEX idx_payments_user_id ON payments(user_id);
CREATE INDEX idx_payments_status ON payments(status);
CREATE INDEX idx_refunds_payment_id ON refunds(payment_id);
```

---

### Phase 3: Implement Services (Day 4-7)

#### Step 3.1: User Service Implementation

**Entity:**

```java
// user-service/src/main/java/com/ecommerce/user/entity/User.java

package com.ecommerce.user.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "users")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class User {
    
    @Id
    @GeneratedValue(strategy = GenerationType.AUTO)
    private UUID id;
    
    @Column(unique = true, nullable = false)
    private String username;
    
    @Column(unique = true, nullable = false)
    private String email;
    
    @Column(name = "password_hash", nullable = false)
    private String passwordHash;
    
    @Column(name = "first_name")
    private String firstName;
    
    @Column(name = "last_name")
    private String lastName;
    
    @Column(name = "phone_number")
    private String phoneNumber;
    
    @Column(nullable = false)
    @Builder.Default
    private String status = "ACTIVE";
    
    @OneToMany(mappedBy = "user", cascade = CascadeType.ALL, orphanRemoval = true)
    @Builder.Default
    private List<UserAddress> addresses = new ArrayList<>();
    
    @CreationTimestamp
    @Column(name = "created_at", updatable = false)
    private LocalDateTime createdAt;
    
    @UpdateTimestamp
    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
```

**Repository:**

```java
// user-service/src/main/java/com/ecommerce/user/repository/UserRepository.java

package com.ecommerce.user.repository;

import com.ecommerce.user.entity.User;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public interface UserRepository extends JpaRepository<User, UUID> {
    Optional<User> findByUsername(String username);
    Optional<User> findByEmail(String email);
    boolean existsByUsername(String username);
    boolean existsByEmail(String email);
}
```

**Service:**

```java
// user-service/src/main/java/com/ecommerce/user/service/UserService.java

package com.ecommerce.user.service;

import com.ecommerce.user.dto.LoginRequest;
import com.ecommerce.user.dto.LoginResponse;
import com.ecommerce.user.dto.RegisterRequest;
import com.ecommerce.user.dto.UserResponse;
import com.ecommerce.user.entity.User;
import com.ecommerce.user.repository.UserRepository;
import com.ecommerce.user.security.JwtTokenProvider;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class UserService {
    
    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtTokenProvider jwtTokenProvider;
    
    @Transactional
    public UserResponse registerUser(RegisterRequest request) {
        log.info("Registering user: {}", request.getUsername());
        
        // Validation
        if (userRepository.existsByUsername(request.getUsername())) {
            throw new RuntimeException("Username already exists");
        }
        if (userRepository.existsByEmail(request.getEmail())) {
            throw new RuntimeException("Email already exists");
        }
        
        // Create user
        User user = User.builder()
                .username(request.getUsername())
                .email(request.getEmail())
                .passwordHash(passwordEncoder.encode(request.getPassword()))
                .firstName(request.getFirstName())
                .lastName(request.getLastName())
                .phoneNumber(request.getPhoneNumber())
                .status("ACTIVE")
                .build();
        
        user = userRepository.save(user);
        log.info("User registered successfully: {}", user.getId());
        
        return mapToResponse(user);
    }
    
    public LoginResponse login(LoginRequest request) {
        log.info("User login attempt: {}", request.getUsername());
        
        User user = userRepository.findByUsername(request.getUsername())
                .orElseThrow(() -> new RuntimeException("Invalid credentials"));
        
        if (!passwordEncoder.matches(request.getPassword(), user.getPasswordHash())) {
            throw new RuntimeException("Invalid credentials");
        }
        
        if (!"ACTIVE".equals(user.getStatus())) {
            throw new RuntimeException("User account is not active");
        }
        
        String token = jwtTokenProvider.generateToken(user);
        
        log.info("User logged in successfully: {}", user.getId());
        
        return LoginResponse.builder()
                .token(token)
                .type("Bearer")
                .userId(user.getId())
                .username(user.getUsername())
                .expiresIn(86400)
                .build();
    }
    
    public UserResponse getUserProfile(UUID userId) {
        User user = userRepository.findById(userId)
                .orElseThrow(() -> new RuntimeException("User not found"));
        return mapToResponse(user);
    }
    
    private UserResponse mapToResponse(User user) {
        return UserResponse.builder()
                .id(user.getId())
                .username(user.getUsername())
                .email(user.getEmail())
                .firstName(user.getFirstName())
                .lastName(user.getLastName())
                .phoneNumber(user.getPhoneNumber())
                .status(user.getStatus())
                .createdAt(user.getCreatedAt())
                .build();
    }
}
```

**Controller:**

```java
// user-service/src/main/java/com/ecommerce/user/controller/UserController.java

package com.ecommerce.user.controller;

import com.ecommerce.user.dto.*;
import com.ecommerce.user.service.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/users")
@RequiredArgsConstructor
public class UserController {
    
    private final UserService userService;
    
    @PostMapping("/register")
    public ResponseEntity<UserResponse> register(@RequestBody RegisterRequest request) {
        UserResponse response = userService.registerUser(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }
    
    @PostMapping("/login")
    public ResponseEntity<LoginResponse> login(@RequestBody LoginRequest request) {
        LoginResponse response = userService.login(request);
        return ResponseEntity.ok(response);
    }
    
    @GetMapping("/profile")
    public ResponseEntity<UserResponse> getProfile(
            @RequestHeader("X-User-Id") UUID userId) {
        UserResponse response = userService.getUserProfile(userId);
        return ResponseEntity.ok(response);
    }
}
```

#### Step 3.2: Inventory Service Implementation

**Key Service Methods:**

```java
// inventory-service/src/main/java/com/ecommerce/inventory/service/InventoryService.java

package com.ecommerce.inventory.service;

import com.ecommerce.common.events.*;
import com.ecommerce.inventory.entity.*;
import com.ecommerce.inventory.repository.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {
    
    private final InventoryRepository inventoryRepository;
    private final InventoryReservationRepository reservationRepository;
    private final ProductRepository productRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    
    @KafkaListener(topics = "inventory-reserve-command", groupId = "inventory-service-group")
    @Transactional
    public void handleReserveInventory(OrderCreatedEvent event) {
        log.info("Received inventory reservation request for order: {}", event.getOrderId());
        
        try {
            // Check and reserve inventory for each item
            for (OrderCreatedEvent.OrderItem item : event.getItems()) {
                Inventory inventory = inventoryRepository.findByProductId(item.getProductId())
                        .orElseThrow(() -> new RuntimeException("Product not found"));
                
                // Check availability
                if (inventory.getAvailableQuantity() < item.getQuantity()) {
                    log.warn("Insufficient inventory for product: {}", item.getProductId());
                    
                    // Publish failure event
                    InventoryReservationFailedEvent failureEvent = InventoryReservationFailedEvent.builder()
                            .orderId(event.getOrderId())
                            .sagaId(event.getSagaId())
                            .reason("Insufficient inventory for product: " + item.getProductId())
                            .failedAt(LocalDateTime.now())
                            .build();
                    
                    kafkaTemplate.send("inventory-reservation-failed-event", failureEvent);
                    return; // Exit without reserving anything
                }
            }
            
            // All checks passed, create reservations
            for (OrderCreatedEvent.OrderItem item : event.getItems()) {
                Inventory inventory = inventoryRepository.findByProductId(item.getProductId())
                        .orElseThrow();
                
                // Update inventory
                inventory.setAvailableQuantity(inventory.getAvailableQuantity() - item.getQuantity());
                inventory.setReservedQuantity(inventory.getReservedQuantity() + item.getQuantity());
                inventoryRepository.save(inventory);
                
                // Create reservation record
                InventoryReservation reservation = InventoryReservation.builder()
                        .orderId(event.getOrderId())
                        .productId(item.getProductId())
                        .quantity(item.getQuantity())
                        .status("RESERVED")
                        .reservationExpiry(LocalDateTime.now().plusMinutes(10))
                        .build();
                reservationRepository.save(reservation);
            }
            
            log.info("Inventory reserved successfully for order: {}", event.getOrderId());
            
            // Publish success event
            InventoryReservedEvent successEvent = InventoryReservedEvent.builder()
                    .orderId(event.getOrderId())
                    .sagaId(event.getSagaId())
                    .reservedAt(LocalDateTime.now())
                    .build();
            
            kafkaTemplate.send("inventory-reserved-event", successEvent);
            
        } catch (Exception e) {
            log.error("Error reserving inventory for order: {}", event.getOrderId(), e);
            
            InventoryReservationFailedEvent failureEvent = InventoryReservationFailedEvent.builder()
                    .orderId(event.getOrderId())
                    .sagaId(event.getSagaId())
                    .reason("Error: " + e.getMessage())
                    .failedAt(LocalDateTime.now())
                    .build();
            
            kafkaTemplate.send("inventory-reservation-failed-event", failureEvent);
        }
    }
    
    @KafkaListener(topics = "inventory-confirm-command", groupId = "inventory-service-group")
    @Transactional
    public void handleConfirmReservation(PaymentCompletedEvent event) {
        log.info("Confirming inventory reservation for order: {}", event.getOrderId());
        
        // Update reservation status
        List<InventoryReservation> reservations = 
                reservationRepository.findByOrderId(event.getOrderId());
        
        for (InventoryReservation reservation : reservations) {
            // Update inventory (already reserved, just update status)
            Inventory inventory = inventoryRepository.findByProductId(reservation.getProductId())
                    .orElseThrow();
            
            inventory.setReservedQuantity(inventory.getReservedQuantity() - reservation.getQuantity());
            // Available quantity already reduced during reservation
            inventoryRepository.save(inventory);
            
            // Update reservation status
            reservation.setStatus("CONFIRMED");
            reservationRepository.save(reservation);
        }
        
        log.info("Inventory confirmed for order: {}", event.getOrderId());
        
        // Publish confirmation event
        InventoryConfirmedEvent confirmEvent = InventoryConfirmedEvent.builder()
                .orderId(event.getOrderId())
                .sagaId(event.getSagaId())
                .confirmedAt(LocalDateTime.now())
                .build();
        
        kafkaTemplate.send("inventory-confirmed-event", confirmEvent);
    }
    
    @KafkaListener(topics = "inventory-release-command", groupId = "inventory-service-group")
    @Transactional
    public void handleReleaseReservation(PaymentFailedEvent event) {
        log.info("Releasing inventory reservation for order: {}", event.getOrderId());
        
        // Compensating transaction: Release reserved inventory
        List<InventoryReservation> reservations = 
                reservationRepository.findByOrderId(event.getOrderId());
        
        for (InventoryReservation reservation : reservations) {
            Inventory inventory = inventoryRepository.findByProductId(reservation.getProductId())
                    .orElseThrow();
            
            // Return inventory to available
            inventory.setAvailableQuantity(inventory.getAvailableQuantity() + reservation.getQuantity());
            inventory.setReservedQuantity(inventory.getReservedQuantity() - reservation.getQuantity());
            inventoryRepository.save(inventory);
            
            // Update reservation status
            reservation.setStatus("RELEASED");
            reservationRepository.save(reservation);
        }
        
        log.info("Inventory released for order: {}", event.getOrderId());
        
        // Publish release event
        InventoryReleasedEvent releaseEvent = InventoryReleasedEvent.builder()
                .orderId(event.getOrderId())
                .sagaId(event.getSagaId())
                .releasedAt(LocalDateTime.now())
                .build();
        
        kafkaTemplate.send("inventory-released-event", releaseEvent);
    }
}
```

#### Step 3.3: Order Service (Saga Orchestrator) Implementation

**Saga Orchestrator:**

```java
// order-service/src/main/java/com/ecommerce/order/saga/OrderSagaOrchestrator.java

package com.ecommerce.order.saga;

import com.ecommerce.common.events.*;
import com.ecommerce.order.entity.*;
import com.ecommerce.order.repository.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderSagaOrchestrator {
    
    private final OrderRepository orderRepository;
    private final SagaStateRepository sagaStateRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    
    @Transactional
    public void startOrderSaga(Order order) {
        log.info("Starting order saga for order: {}", order.getId());
        
        // Create saga state
        UUID sagaId = UUID.randomUUID();
        SagaState sagaState = SagaState.builder()
                .sagaId(sagaId)
                .orderId(order.getId())
                .currentStep("INVENTORY_RESERVATION")
                .status("IN_PROGRESS")
                .build();
        sagaStateRepository.save(sagaState);
        
        // Update order with saga ID
        order.setSagaId(sagaId);
        order.setSagaStatus("IN_PROGRESS");
        orderRepository.save(order);
        
        // Publish inventory reservation command
        OrderCreatedEvent event = buildOrderCreatedEvent(order, sagaId);
        kafkaTemplate.send("inventory-reserve-command", event);
        
        log.info("Inventory reservation command sent for order: {}", order.getId());
    }
    
    @KafkaListener(topics = "inventory-reserved-event", groupId = "order-service-group")
    @Transactional
    public void onInventoryReserved(InventoryReservedEvent event) {
        log.info("Inventory reserved for order: {}", event.getOrderId());
        
        // Update saga state
        SagaState sagaState = sagaStateRepository.findBySagaId(event.getSagaId())
                .orElseThrow();
        sagaState.setCurrentStep("PAYMENT_PROCESSING");
        sagaStateRepository.save(sagaState);
        
        // Update order status
        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();
        order.setStatus("INVENTORY_RESERVED");
        orderRepository.save(order);
        
        // Publish payment processing command
        PaymentProcessCommand paymentCommand = PaymentProcessCommand.builder()
                .orderId(event.getOrderId())
                .userId(order.getUserId())
                .sagaId(event.getSagaId())
                .amount(order.getTotalAmount())
                .currency(order.getCurrency())
                .build();
        
        kafkaTemplate.send("payment-process-command", paymentCommand);
        
        log.info("Payment processing command sent for order: {}", event.getOrderId());
    }
    
    @KafkaListener(topics = "payment-completed-event", groupId = "order-service-group")
    @Transactional
    public void onPaymentCompleted(PaymentCompletedEvent event) {
        log.info("Payment completed for order: {}", event.getOrderId());
        
        // Update saga state
        SagaState sagaState = sagaStateRepository.findBySagaId(event.getSagaId())
                .orElseThrow();
        sagaState.setCurrentStep("INVENTORY_CONFIRMATION");
        sagaStateRepository.save(sagaState);
        
        // Update order status
        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();
        order.setStatus("PAYMENT_COMPLETED");
        orderRepository.save(order);
        
        // Publish inventory confirmation command
        kafkaTemplate.send("inventory-confirm-command", event);
        
        log.info("Inventory confirmation command sent for order: {}", event.getOrderId());
    }
    
    @KafkaListener(topics = "inventory-confirmed-event", groupId = "order-service-group")
    @Transactional
    public void onInventoryConfirmed(InventoryConfirmedEvent event) {
        log.info("Inventory confirmed for order: {}", event.getOrderId());
        
        // Update saga state
        SagaState sagaState = sagaStateRepository.findBySagaId(event.getSagaId())
                .orElseThrow();
        sagaState.setCurrentStep("ORDER_COMPLETION");
        sagaState.setStatus("COMPLETED");
        sagaState.setCompletedAt(LocalDateTime.now());
        sagaStateRepository.save(sagaState);
        
        // Update order status
        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();
        order.setStatus("CONFIRMED");
        order.setSagaStatus("COMPLETED");
        orderRepository.save(order);
        
        // Publish order confirmed event
        OrderConfirmedEvent confirmedEvent = OrderConfirmedEvent.builder()
                .orderId(event.getOrderId())
                .sagaId(event.getSagaId())
                .confirmedAt(LocalDateTime.now())
                .build();
        
        kafkaTemplate.send("order-confirmed-event", confirmedEvent);
        
        log.info("Order saga completed successfully for order: {}", event.getOrderId());
    }
    
    // Compensation handlers
    
    @KafkaListener(topics = "inventory-reservation-failed-event", groupId = "order-service-group")
    @Transactional
    public void onInventoryReservationFailed(InventoryReservationFailedEvent event) {
        log.error("Inventory reservation failed for order: {}", event.getOrderId());
        
        // Update saga state
        SagaState sagaState = sagaStateRepository.findBySagaId(event.getSagaId())
                .orElseThrow();
        sagaState.setStatus("FAILED");
        sagaState.setErrorMessage(event.getReason());
        sagaState.setCompletedAt(LocalDateTime.now());
        sagaStateRepository.save(sagaState);
        
        // Update order status
        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();
        order.setStatus("FAILED");
        order.setSagaStatus("FAILED");
        orderRepository.save(order);
        
        log.info("Order marked as failed: {}", event.getOrderId());
    }
    
    @KafkaListener(topics = "payment-failed-event", groupId = "order-service-group")
    @Transactional
    public void onPaymentFailed(PaymentFailedEvent event) {
        log.error("Payment failed for order: {}", event.getOrderId());
        
        // Update saga state to compensating
        SagaState sagaState = sagaStateRepository.findBySagaId(event.getSagaId())
                .orElseThrow();
        sagaState.setCurrentStep("COMPENSATION");
        sagaState.setStatus("COMPENSATING");
        sagaState.setErrorMessage(event.getReason());
        sagaStateRepository.save(sagaState);
        
        // Publish inventory release command (compensation)
        InventoryReleaseCommand releaseCommand = InventoryReleaseCommand.builder()
                .orderId(event.getOrderId())
                .sagaId(event.getSagaId())
                .build();
        
        kafkaTemplate.send("inventory-release-command", event);
        
        log.info("Inventory release command sent (compensation) for order: {}", event.getOrderId());
    }
    
    @KafkaListener(topics = "inventory-released-event", groupId = "order-service-group")
    @Transactional
    public void onInventoryReleased(InventoryReleasedEvent event) {
        log.info("Inventory released (compensation) for order: {}", event.getOrderId());
        
        // Update saga state
        SagaState sagaState = sagaStateRepository.findBySagaId(event.getSagaId())
                .orElseThrow();
        sagaState.setStatus("FAILED");
        sagaState.setCompletedAt(LocalDateTime.now());
        sagaStateRepository.save(sagaState);
        
        // Update order status
        Order order = orderRepository.findById(event.getOrderId()).orElseThrow();
        order.setStatus("FAILED");
        order.setSagaStatus("FAILED");
        orderRepository.save(order);
        
        log.info("Order compensation completed for order: {}", event.getOrderId());
    }
    
    private OrderCreatedEvent buildOrderCreatedEvent(Order order, UUID sagaId) {
        // Build event from order
        // Implementation details...
        return OrderCreatedEvent.builder()
                .orderId(order.getId())
                .userId(order.getUserId())
                .sagaId(sagaId)
                .totalAmount(order.getTotalAmount())
                .createdAt(LocalDateTime.now())
                .build();
    }
}
```

#### Step 3.4: Payment Service (Mock) Implementation

```java
// payment-service/src/main/java/com/ecommerce/payment/service/PaymentService.java

package com.ecommerce.payment.service;

import com.ecommerce.common.events.*;
import com.ecommerce.payment.entity.Payment;
import com.ecommerce.payment.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Random;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {
    
    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Random random = new Random();
    
    @Value("${payment.mock.success-rate:0.8}")
    private double successRate;
    
    @KafkaListener(topics = "payment-process-command", groupId = "payment-service-group")
    @Transactional
    public void processPayment(PaymentProcessCommand command) {
        log.info("Processing payment for order: {}", command.getOrderId());
        
        // Mock payment processing
        boolean success = random.nextDouble() < successRate;
        
        Payment payment = Payment.builder()
                .paymentReference("PAY-" + System.currentTimeMillis())
                .orderId(command.getOrderId())
                .userId(command.getUserId())
                .amount(command.getAmount())
                .currency(command.getCurrency())
                .paymentMethod("CREDIT_CARD")
                .build();
        
        if (success) {
            payment.setStatus("COMPLETED");
            payment.setTransactionId("MOCK_TXN_" + UUID.randomUUID());
            paymentRepository.save(payment);
            
            log.info("Payment successful for order: {}", command.getOrderId());
            
            // Publish success event
            PaymentCompletedEvent event = PaymentCompletedEvent.builder()
                    .paymentId(payment.getId())
                    .orderId(command.getOrderId())
                    .sagaId(command.getSagaId())
                    .amount(payment.getAmount())
                    .transactionId(payment.getTransactionId())
                    .completedAt(LocalDateTime.now())
                    .build();
            
            kafkaTemplate.send("payment-completed-event", event);
            
        } else {
            payment.setStatus("FAILED");
            payment.setFailureReason("Insufficient funds (MOCK)");
            paymentRepository.save(payment);
            
            log.warn("Payment failed for order: {}", command.getOrderId());
            
            // Publish failure event
            PaymentFailedEvent event = PaymentFailedEvent.builder()
                    .orderId(command.getOrderId())
                    .sagaId(command.getSagaId())
                    .reason("Insufficient funds (MOCK)")
                    .failedAt(LocalDateTime.now())
                    .build();
            
            kafkaTemplate.send("payment-failed-event", event);
        }
    }
}
```

---

### Phase 4: Kafka Setup (Day 8)

#### Step 4.1: Docker Compose for Local Development

Create `docker-compose.yml` in project root:

```yaml
version: '3.8'

services:
  # Kafka Infrastructure Only (Databases are on Neon)
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      KAFKA_LOG_RETENTION_HOURS: 168

  # Kafka UI (for monitoring)
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "8090:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
```

**To start Kafka:**

```bash
docker-compose up -d
```

**Note:** Databases are on Neon (cloud), so no local PostgreSQL needed!

---

## 10. Configuration Templates

### CORS Configuration (for OJET Frontend)

Add to each service's main application class:

---

## 11. Testing Strategy

### Postman Collection Structure

**Collection: E-commerce Microservices POC**

**Folder 1: User Service**
- Register User
- Login User
- Get User Profile
- Add Address

**Folder 2: Inventory Service**
- Create Product
- Get All Products
- Get Product by ID
- Update Inventory

**Folder 3: Order Flow (Saga Testing)**
- Create Order (Happy Path - Success)
- Create Order (Failure Path - Insufficient Inventory)
- Create Order (Failure Path - Payment Failure)
- Get Order Status
- Get Order Events

**Folder 4: Payment Service**
- Get Payment Status
- Initiate Refund

### Test Scenarios

**Scenario 1: Successful Order Flow**

```
1. POST /api/users/register
   → Get userId

2. POST /api/products (create 2 products)
   → Get productId1, productId2

3. PUT /api/products/{id}/inventory (add stock: 100 each)

4. POST /api/orders
   Body: {
     userId: {userId},
     items: [
       {productId: {productId1}, quantity: 2},
       {productId: {productId2}, quantity: 1}
     ]
   }
   → Get orderId

5. Wait 5 seconds

6. GET /api/orders/{orderId}
   Expected: status = "CONFIRMED", sagaStatus = "COMPLETED"

7. GET /api/products/{productId1}/inventory
   Expected: availableQuantity = 98, reservedQuantity = 0

8. GET /api/payments/{orderId}
   Expected: status = "COMPLETED"
```

**Scenario 2: Insufficient Inventory Failure**

```
1. Create product with low stock (quantity: 1)

2. POST /api/orders
   Body: {
     userId: {userId},
     items: [{productId: {productId}, quantity: 5}]
   }

3. Wait 5 seconds

4. GET /api/orders/{orderId}
   Expected: status = "FAILED", reason = "Insufficient inventory"

5. GET /api/products/{productId}/inventory
   Expected: availableQuantity = 1 (unchanged)
```

**Scenario 3: Payment Failure (Compensation)**

```
1. Create product with sufficient stock

2. POST /api/orders (multiple times until payment fails)

3. GET /api/orders/{orderId}
   Expected: status = "FAILED"

4. GET /api/products/{productId}/inventory
   Expected: inventory released (back to original)

5. GET /api/payments/{orderId}
   Expected: status = "FAILED"
```

---

## 12. OJET Frontend Implementation (Phase 5: Days 9-12)

### Step 5.1: Setup OJET Project

**Install OJET CLI:**

```bash
npm install -g @oracle/ojet-cli

# Create OJET app
ojet create ecommerce-frontend --template=navbar

cd ecommerce-frontend
```

### Step 5.2: Project Structure

```
ecommerce-frontend/
├── src/
│   ├── js/
│   │   ├── viewModels/
│   │   │   ├── dashboard.js
│   │   │   ├── products.js
│   │   │   ├── productDetail.js
│   │   │   ├── cart.js
│   │   │   ├── checkout.js
│   │   │   ├── orders.js
│   │   │   └── login.js
│   │   ├── views/
│   │   │   ├── dashboard.html
│   │   │   ├── products.html
│   │   │   ├── productDetail.html
│   │   │   ├── cart.html
│   │   │   ├── checkout.html
│   │   │   ├── orders.html
│   │   │   └── login.html
│   │   └── services/
│   │       ├── ProductService.js
│   │       ├── OrderService.js
│   │       └── UserService.js
│   └── css/
│       └── app.css
```

### Step 5.3: Configure API Services

**src/js/services/ProductService.js**

```javascript
define(['ojs/ojrestdataprovider'], function(RESTDataProvider) {
    'use strict';

    class ProductService {
        constructor() {
            this.baseUrl = 'http://localhost:8083/api/products';
        }

        // Get all products with REST Data Provider
        getProductsDataProvider() {
            return new RESTDataProvider({
                keyAttributes: 'id',
                url: this.baseUrl,
                transforms: {
                    fetchFirst: {
                        request: async (options) => {
                            const url = new URL(this.baseUrl);
                            const headers = new Headers();
                            headers.append('Content-Type', 'application/json');
                            return new Request(url.href, {
                                method: 'GET',
                                headers: headers
                            });
                        },
                        response: async ({ body }) => {
                            const data = body.content || body; // Handle paginated response
                            return { data };
                        }
                    }
                }
            });
        }

        // Get product by ID
        async getProductById(productId) {
            const response = await fetch(`${this.baseUrl}/${productId}`);
            if (!response.ok) throw new Error('Failed to fetch product');
            return await response.json();
        }

        // Check inventory
        async getInventory(productId) {
            const response = await fetch(`${this.baseUrl}/${productId}/inventory`);
            if (!response.ok) throw new Error('Failed to fetch inventory');
            return await response.json();
        }
    }

    return new ProductService();
});
```

**src/js/services/OrderService.js**

```javascript
define([], function() {
    'use strict';

    class OrderService {
        constructor() {
            this.baseUrl = 'http://localhost:8082/api/orders';
        }

        // Create order
        async createOrder(orderData) {
            const token = localStorage.getItem('authToken');
            const response = await fetch(this.baseUrl, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    'Authorization': `Bearer ${token}`
                },
                body: JSON.stringify(orderData)
            });
            
            if (!response.ok) throw new Error('Failed to create order');
            return await response.json();
        }

        // Get order by ID
        async getOrderById(orderId) {
            const token = localStorage.getItem('authToken');
            const response = await fetch(`${this.baseUrl}/${orderId}`, {
                headers: {
                    'Authorization': `Bearer ${token}`
                }
            });
            
            if (!response.ok) throw new Error('Failed to fetch order');
            return await response.json();
        }

        // Get user orders
        async getUserOrders(userId) {
            const token = localStorage.getItem('authToken');
            const response = await fetch(`${this.baseUrl}/user/${userId}`, {
                headers: {
                    'Authorization': `Bearer ${token}`
                }
            });
            
            if (!response.ok) throw new Error('Failed to fetch orders');
            return await response.json();
        }

        // Poll order status (for saga completion)
        async pollOrderStatus(orderId, maxAttempts = 10) {
            for (let i = 0; i < maxAttempts; i++) {
                const order = await this.getOrderById(orderId);
                if (order.sagaStatus === 'COMPLETED' || order.sagaStatus === 'FAILED') {
                    return order;
                }
                await new Promise(resolve => setTimeout(resolve, 2000)); // Wait 2 seconds
            }
            throw new Error('Order processing timeout');
        }
    }

    return new OrderService();
});
```

**src/js/services/UserService.js**

```javascript
define([], function() {
    'use strict';

    class UserService {
        constructor() {
            this.baseUrl = 'http://localhost:8081/api/users';
        }

        // Login
        async login(username, password) {
            const response = await fetch(`${this.baseUrl}/login`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ username, password })
            });
            
            if (!response.ok) throw new Error('Login failed');
            const data = await response.json();
            
            // Store token
            localStorage.setItem('authToken', data.token);
            localStorage.setItem('userId', data.userId);
            
            return data;
        }

        // Register
        async register(userData) {
            const response = await fetch(`${this.baseUrl}/register`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(userData)
            });
            
            if (!response.ok) throw new Error('Registration failed');
            return await response.json();
        }

        // Logout
        logout() {
            localStorage.removeItem('authToken');
            localStorage.removeItem('userId');
        }

        // Check if logged in
        isLoggedIn() {
            return !!localStorage.getItem('authToken');
        }

        // Get user ID
        getUserId() {
            return localStorage.getItem('userId');
        }
    }

    return new UserService();
});
```

### Step 5.4: Product Listing Page

**src/js/viewModels/products.js**

```javascript
define(['knockout', 'ojs/ojcontext', 'services/ProductService', 
        'ojs/ojarraydataprovider', 'ojs/ojknockout', 'ojs/ojtable', 
        'ojs/ojbutton', 'ojs/ojinputtext'],
function(ko, Context, ProductService, ArrayDataProvider) {
    'use strict';

    function ProductsViewModel() {
        var self = this;
        
        self.products = ko.observableArray([]);
        self.dataProvider = ko.observable();
        self.searchQuery = ko.observable('');
        
        // Load products
        self.loadProducts = async function() {
            try {
                const response = await fetch('http://localhost:8083/api/products');
                const data = await response.json();
                self.products(data.content || data);
                self.dataProvider(new ArrayDataProvider(self.products, { keyAttributes: 'id' }));
            } catch (error) {
                console.error('Error loading products:', error);
            }
        };
        
        // Add to cart
        self.addToCart = function(product) {
            let cart = JSON.parse(localStorage.getItem('cart') || '[]');
            const existingItem = cart.find(item => item.productId === product.id);
            
            if (existingItem) {
                existingItem.quantity += 1;
            } else {
                cart.push({
                    productId: product.id,
                    name: product.name,
                    price: product.price,
                    quantity: 1
                });
            }
            
            localStorage.setItem('cart', JSON.stringify(cart));
            alert('Product added to cart!');
        };
        
        // Initialize
        self.connected = function() {
            self.loadProducts();
        };
    }

    return ProductsViewModel;
});
```

**src/js/views/products.html**

```html
<div class="oj-hybrid-padding">
    <h1>Products</h1>
    
    <div class="oj-flex">
        <oj-input-text 
            class="oj-flex-item" 
            placeholder="Search products..." 
            value="{{searchQuery}}">
        </oj-input-text>
    </div>

    <oj-table 
        data="[[dataProvider]]"
        columns='[
            {"headerText": "Name", "field": "name"},
            {"headerText": "Category", "field": "category"},
            {"headerText": "Price", "field": "price", "template": "priceTemplate"},
            {"headerText": "Status", "field": "status"},
            {"headerText": "Actions", "template": "actionTemplate"}
        ]'
        class="oj-table-stretch">
        
        <template slot="priceTemplate" data-oj-as="cell">
            <span>$<oj-bind-text value="[[cell.data]]"></oj-bind-text></span>
        </template>
        
        <template slot="actionTemplate" data-oj-as="cell">
            <oj-button 
                on-oj-action="[[function() { addToCart(cell.row); }]]">
                Add to Cart
            </oj-button>
        </template>
    </oj-table>
</div>
```

### Step 5.5: Shopping Cart Page

**src/js/viewModels/cart.js**

```javascript
define(['knockout', 'ojs/ojarraydataprovider', 'ojs/ojknockout', 'ojs/ojtable', 'ojs/ojbutton'],
function(ko, ArrayDataProvider) {
    'use strict';

    function CartViewModel() {
        var self = this;
        
        self.cartItems = ko.observableArray([]);
        self.dataProvider = ko.observable();
        self.totalAmount = ko.computed(function() {
            return self.cartItems().reduce((sum, item) => 
                sum + (item.price * item.quantity), 0).toFixed(2);
        });
        
        // Load cart
        self.loadCart = function() {
            const cart = JSON.parse(localStorage.getItem('cart') || '[]');
            self.cartItems(cart);
            self.dataProvider(new ArrayDataProvider(self.cartItems, { keyAttributes: 'productId' }));
        };
        
        // Update quantity
        self.updateQuantity = function(item, delta) {
            item.quantity += delta;
            if (item.quantity <= 0) {
                self.removeItem(item);
            } else {
                localStorage.setItem('cart', JSON.stringify(self.cartItems()));
                self.cartItems.valueHasMutated();
            }
        };
        
        // Remove item
        self.removeItem = function(item) {
            self.cartItems.remove(item);
            localStorage.setItem('cart', JSON.stringify(self.cartItems()));
        };
        
        // Proceed to checkout
        self.proceedToCheckout = function() {
            window.location.hash = 'checkout';
        };
        
        // Initialize
        self.connected = function() {
            self.loadCart();
        };
    }

    return CartViewModel;
});
```

### Step 5.6: Checkout Page (Saga Trigger)

**src/js/viewModels/checkout.js**

```javascript
define(['knockout', 'services/OrderService', 'services/UserService', 
        'ojs/ojknockout', 'ojs/ojbutton', 'ojs/ojprogress-circle'],
function(ko, OrderService, UserService) {
    'use strict';

    function CheckoutViewModel() {
        var self = this;
        
        self.cartItems = ko.observableArray([]);
        self.totalAmount = ko.observable(0);
        self.isProcessing = ko.observable(false);
        self.orderStatus = ko.observable('');
        self.orderId = ko.observable('');
        
        // Load cart
        self.loadCart = function() {
            const cart = JSON.parse(localStorage.getItem('cart') || '[]');
            self.cartItems(cart);
            const total = cart.reduce((sum, item) => sum + (item.price * item.quantity), 0);
            self.totalAmount(total.toFixed(2));
        };
        
        // Place order (Triggers Saga!)
        self.placeOrder = async function() {
            if (!UserService.isLoggedIn()) {
                alert('Please login first');
                window.location.hash = 'login';
                return;
            }
            
            self.isProcessing(true);
            self.orderStatus('Creating order...');
            
            try {
                const userId = UserService.getUserId();
                const items = self.cartItems().map(item => ({
                    productId: item.productId,
                    quantity: item.quantity
                }));
                
                // Create order (starts saga)
                const order = await OrderService.createOrder({
                    userId: userId,
                    items: items
                });
                
                self.orderId(order.orderId);
                self.orderStatus('Processing payment...');
                
                // Poll for saga completion
                const finalOrder = await OrderService.pollOrderStatus(order.orderId);
                
                if (finalOrder.status === 'CONFIRMED') {
                    self.orderStatus('Order confirmed!');
                    localStorage.removeItem('cart'); // Clear cart
                    
                    setTimeout(() => {
                        window.location.hash = `orders`;
                    }, 2000);
                } else {
                    self.orderStatus(`Order failed: ${finalOrder.status}`);
                }
                
            } catch (error) {
                self.orderStatus('Error: ' + error.message);
            } finally {
                self.isProcessing(false);
            }
        };
        
        // Initialize
        self.connected = function() {
            self.loadCart();
        };
    }

    return CheckoutViewModel;
});
```

**src/js/views/checkout.html**

```html
<div class="oj-hybrid-padding">
    <h1>Checkout</h1>
    
    <div class="oj-panel">
        <h3>Order Summary</h3>
        <ul data-bind="foreach: cartItems">
            <li>
                <span data-bind="text: name"></span> x 
                <span data-bind="text: quantity"></span> = 
                $<span data-bind="text: (price * quantity).toFixed(2)"></span>
            </li>
        </ul>
        <hr/>
        <h2>Total: $<span data-bind="text: totalAmount"></span></h2>
    </div>
    
    <div data-bind="visible: isProcessing" class="oj-flex-item">
        <oj-progress-circle value="-1"></oj-progress-circle>
        <p data-bind="text: orderStatus"></p>
    </div>
    
    <div data-bind="visible: !isProcessing()">
        <oj-button 
            chroming="callToAction"
            on-oj-action="[[placeOrder]]">
            Place Order
        </oj-button>
    </div>
    
    <div data-bind="visible: orderId()">
        <p>Order ID: <span data-bind="text: orderId"></span></p>
        <p data-bind="text: orderStatus"></p>
    </div>
</div>
```

### Step 5.7: Orders Page (View Saga Results)

**src/js/viewModels/orders.js**

```javascript
define(['knockout', 'services/OrderService', 'services/UserService',
        'ojs/ojarraydataprovider', 'ojs/ojknockout', 'ojs/ojtable'],
function(ko, OrderService, UserService, ArrayDataProvider) {
    'use strict';

    function OrdersViewModel() {
        var self = this;
        
        self.orders = ko.observableArray([]);
        self.dataProvider = ko.observable();
        
        // Load orders
        self.loadOrders = async function() {
            try {
                const userId = UserService.getUserId();
                const response = await OrderService.getUserOrders(userId);
                self.orders(response.content || response);
                self.dataProvider(new ArrayDataProvider(self.orders, { keyAttributes: 'id' }));
            } catch (error) {
                console.error('Error loading orders:', error);
            }
        };
        
        // View order details
        self.viewOrder = async function(orderId) {
            try {
                const order = await OrderService.getOrderById(orderId);
                alert(JSON.stringify(order, null, 2));
            } catch (error) {
                console.error('Error viewing order:', error);
            }
        };
        
        // Initialize
        self.connected = function() {
            self.loadOrders();
        };
    }

    return OrdersViewModel;
});
```

### Step 5.8: Enable CORS in Spring Services

Add to each microservice:

```java
@Configuration
public class CorsConfig {
    @Bean
    public WebMvcConfigurer corsConfigurer() {
        return new WebMvcConfigurer() {
            @Override
            public void addCorsMappings(CorsRegistry registry) {
                registry.addMapping("/api/**")
                        .allowedOrigins("http://localhost:8000") // OJET default port
                        .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
                        .allowedHeaders("*")
                        .allowCredentials(true);
            }
        };
    }
}
```

### Step 5.9: Run OJET Application

```bash
cd ecommerce-frontend
ojet serve
```

**Access:** http://localhost:8000

---

## 13. Complete Workflow Demo

**Backend + Frontend Together:**

1. **Start Kafka:** `docker-compose up -d`
2. **Start all microservices:** (4 terminals)
3. **Start OJET:** `ojet serve`
4. **Demo Flow:**
   - Register user
   - Browse products
   - Add to cart
   - Checkout (triggers saga)
   - Watch order status change in real-time
   - View confirmed orders

---

## 14. Future Enhancements

### Phase 3: Advanced Features

- API Gateway (Spring Cloud Gateway)
- Service Discovery (Eureka)
- Circuit Breaker (Resilience4j)
- Distributed Tracing (Zipkin/Jaeger)
- Centralized Configuration (Spring Cloud Config)
- Real payment gateway integration
- Advanced search with Elasticsearch
- Caching with Redis
- Rate limiting
- API versioning

---

## 15. Deployment Checklist

- [ ] Neon PostgreSQL databases created (4 databases)
- [ ] Connection strings added to .env file
- [ ] Kafka running via docker-compose
- [ ] Environment variables configured
- [ ] All services build successfully
- [ ] All services start without errors
- [ ] Flyway migrations executed successfully
- [ ] Postman collection tested
- [ ] OJET frontend running
- [ ] CORS configured in all services
- [ ] End-to-end order flow tested
- [ ] Documentation updated
- [ ] Git repository setup
- [ ] README.md with setup instructions

---

## 16. Quick Start Commands

```bash
# 1. Setup Neon Databases (do this first!)
# - Go to https://neon.tech
# - Create 4 databases
# - Add connection strings to .env file

# 2. Start Kafka infrastructure only
docker-compose up -d

# 3. Build all services
cd ecommerce-microservices
mvn clean install

# 4. Run all microservices (in separate terminals)

# Terminal 1 - User Service
cd user-service
mvn spring-boot:run

# Terminal 2 - Inventory Service
cd inventory-service
mvn spring-boot:run

# Terminal 3 - Order Service
cd order-service
mvn spring-boot:run

# Terminal 4 - Payment Service
cd payment-service
mvn spring-boot:run

# 5. Run OJET Frontend (Terminal 5)
cd ecommerce-frontend
ojet serve

# 6. Access applications
# - OJET Frontend: http://localhost:8000
# - Kafka UI: http://localhost:8090
# - User Service: http://localhost:8081
# - Order Service: http://localhost:8082
# - Inventory Service: http://localhost:8083
# - Payment Service: http://localhost:8084

# 7. Check Kafka topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## 17. Troubleshooting

**Issue: Kafka connection refused**
```bash
# Check Kafka is running
docker ps | grep kafka

# Restart Kafka
docker-compose restart kafka
```

**Issue: Database connection error**
```bash
# Check your .env file has correct Neon URLs
# Verify format: postgresql://user:pass@host/dbname?sslmode=require
# Test connection manually:
psql "postgresql://user:pass@host/dbname?sslmode=require"
```

**Issue: Flyway migration fails**
```bash
# Check Neon database is accessible
# Verify connection string in application.yml
# Check Flyway SQL files syntax
```

**Issue: Saga not completing**
```bash
# Check Kafka UI for messages: http://localhost:8090
# Verify all services are consuming from topics
# Check service logs for errors
# Verify payment service is running (mock has 20% failure rate)
```

**Issue: OJET CORS errors**
```bash
# Ensure CorsConfig is added to all Spring services
# Check browser console for specific CORS error
# Verify services are running on correct ports
```

---

## END OF PLAN

**This plan is ready for implementation. An AI agent or developer can follow this step-by-step to build the complete E-commerce microservices application with Saga pattern, Kafka event streaming, and OJET frontend.**

**Estimated Implementation Time: 10-12 days**

**Technology Summary:**
- ✅ 4 Microservices (Spring Boot 3 + Java 17)
- ✅ Neon PostgreSQL (Cloud, Free Tier, No local DB needed)
- ✅ Apache Kafka (Event Streaming)
- ✅ Saga Pattern (Orchestration)
- ✅ OJET Frontend (Full UI)

**Success Criteria:**
✅ All 4 Neon databases created and connected  
✅ All 4 microservices running independently  
✅ Kafka event streaming working  
✅ Saga pattern implemented and tested  
✅ Happy path: Order creation → Inventory reservation → Payment → Confirmation  
✅ Failure path: Compensation working correctly (inventory released on payment failure)  
✅ All APIs testable via Postman  
✅ Event sourcing implemented in Order Service  
✅ OJET frontend displaying products  
✅ Shopping cart functionality working  
✅ Checkout flow triggers saga from UI  
✅ Order status updates visible in real-time  
✅ End-to-end demo: UI → API → Kafka → Saga → Database  

**What You'll Be Able to Demo:**
1. Open OJET frontend (http://localhost:8000)
2. Register and login
3. Browse products from Inventory Service
4. Add products to cart
5. Checkout (triggers distributed saga)
6. Watch Kafka UI showing events flowing
7. See order status change from PENDING → CONFIRMED
8. View all orders with saga status
9. Test failure scenario (payment fails, inventory released automatically)
10. Full microservices architecture with event-driven communication!
