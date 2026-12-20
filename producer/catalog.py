"""Realistic sample catalog, customers, and payment metadata for event simulation."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Product:
    product_id: str
    product_name: str
    category: str
    unit_price: float


@dataclass(frozen=True)
class Customer:
    customer_id: str
    name: str
    city: str


PRODUCTS: tuple[Product, ...] = (
    Product("PRD-1001", "Wireless Noise-Cancelling Headphones", "Audio", 4999.00),
    Product("PRD-1002", "Mechanical Keyboard (Hot-Swappable)", "Accessories", 3499.00),
    Product("PRD-1003", "27-Inch 4K IPS Monitor", "Monitors", 22999.00),
    Product("PRD-1004", "Ergonomic Wireless Mouse", "Accessories", 1899.00),
    Product("PRD-1005", "USB-C 8-in-1 Multiport Hub", "Accessories", 2199.00),
    Product("PRD-1006", "Smart Fitness Watch Pro", "Wearables", 6499.00),
    Product("PRD-1007", "Portable Bluetooth Speaker", "Audio", 2799.00),
    Product("PRD-1008", "1TB NVMe External SSD", "Storage", 7999.00),
    Product("PRD-1009", "Adjustable Aluminum Laptop Stand", "Workspace", 1499.00),
    Product("PRD-1010", "1080p Autofocus Webcam", "Accessories", 2999.00),
    Product("PRD-1011", "LED Desk Lamp with Dimmer", "Workspace", 1299.00),
    Product("PRD-1012", "Insulated Steel Travel Mug 500ml", "Lifestyle", 799.00),
    Product("PRD-1013", "65W GaN Fast Charger", "Power", 1999.00),
    Product("PRD-1014", "Water-Resistant Laptop Backpack", "Lifestyle", 2499.00),
    Product("PRD-1015", "Compact Espresso Maker", "Home & Kitchen", 8999.00),
    Product("PRD-1016", "Air Fryer 4.5L Digital", "Home & Kitchen", 5499.00),
    Product("PRD-1017", "True Wireless Earbuds ANC", "Audio", 3299.00),
    Product("PRD-1018", "Ceramic Pour-Over Coffee Set", "Home & Kitchen", 1699.00),
)

CUSTOMERS: tuple[Customer, ...] = (
    Customer("CUST-101", "Aarav Reddy", "Hyderabad"),
    Customer("CUST-102", "Ananya Sharma", "Bengaluru"),
    Customer("CUST-103", "Rohan Kulkarni", "Pune"),
    Customer("CUST-104", "Diya Nair", "Kochi"),
    Customer("CUST-105", "Karthik Verma", "Hyderabad"),
    Customer("CUST-106", "Meera Iyer", "Chennai"),
    Customer("CUST-107", "Siddharth Rao", "Hyderabad"),
    Customer("CUST-108", "Priya Menon", "Mumbai"),
    Customer("CUST-109", "Vikram Desai", "Ahmedabad"),
    Customer("CUST-110", "Neha Gupta", "New Delhi"),
    Customer("CUST-111", "Arjun Joshi", "Jaipur"),
    Customer("CUST-112", "Sneha Patel", "Surat"),
    Customer("CUST-113", "Aditya Pillai", "Thiruvananthapuram"),
    Customer("CUST-114", "Ishita Banerjee", "Kolkata"),
    Customer("CUST-115", "Rahul Choudhary", "Hyderabad"),
    Customer("CUST-116", "Kavya Sundaram", "Coimbatore"),
)

PAYMENT_METHODS: tuple[str, ...] = (
    "UPI",
    "CREDIT_CARD",
    "DEBIT_CARD",
    "NET_BANKING",
    "WALLET",
)

FAILURE_REASONS: tuple[str, ...] = (
    "INSUFFICIENT_FUNDS",
    "CARD_DECLINED_BY_ISSUER",
    "UPI_TIMEOUT",
    "GATEWAY_ERROR",
    "AUTHENTICATION_FAILED",
)

CANCELLATION_REASONS: tuple[str, ...] = (
    "CUSTOMER_REQUEST",
    "CHANGED_MIND",
    "PAYMENT_ISSUE",
    "FOUND_BETTER_PRICE",
    "DELIVERY_DELAY",
)
