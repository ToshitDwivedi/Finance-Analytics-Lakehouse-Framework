"""
Finance Data Generator
Generates realistic financial data for the lakehouse demo: Spend, Suppliers, Budgets
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import os

# Set random seed for reproducibility
np.random.seed(42)

# Output directory
OUTPUT_DIR = os.path.dirname(os.path.abspath(__file__))

# Generate Suppliers (formerly Customers/Suppliers context)
print("Generating suppliers...")
num_suppliers = 500

suppliers = pd.DataFrame({
    'supplier_id': range(1, num_suppliers + 1),
    'supplier_name': [f"Supplier_{i}_Corp" for i in range(1, num_suppliers + 1)],
    'category': np.random.choice(['IT Services', 'Consulting', 'Office Supplies', 'Marketing', 'Logistics', 'Facilities', 'Software', 'Travel'], num_suppliers),
    'payment_terms': np.random.choice(['Net30', 'Net45', 'Net60', 'Immediate'], num_suppliers),
    'risk_score': np.random.randint(1, 100, num_suppliers), # 1-100, higher is safer
    'contract_start_date': [datetime(2022, 1, 1) + timedelta(days=int(x)) for x in np.random.randint(0, 730, num_suppliers)]
})

# Generate Cost Centers (Internal Business Units)
print("Generating cost centers...")
cost_centers = ['CC-101-IT', 'CC-102-HR', 'CC-103-MKT', 'CC-104-OPS', 'CC-105-FIN', 'CC-106-ENG', 'CC-107-SALES']

# Generate Budgets (Monthly planned spend)
print("Generating budgets...")
budget_list = []
months = pd.date_range(start='2024-01-01', end='2024-12-01', freq='MS')

for cc in cost_centers:
    for month in months:
        budget_list.append({
            'cost_center': cc,
            'month': month.strftime('%Y-%m-%d'),
            'budget_amount': np.random.uniform(50000, 500000) # Monthly budget
        })

budgets = pd.DataFrame(budget_list)

# Generate Transactions (Spend Data)
print("Generating transactions...")
num_transactions = 100000

transactions = pd.DataFrame({
    'transaction_id': range(1, num_transactions + 1),
    'supplier_id': np.random.randint(1, num_suppliers + 1, num_transactions),
    'cost_center': np.random.choice(cost_centers, num_transactions),
    'transaction_date': [datetime(2024, 1, 1) + timedelta(days=int(x)) for x in np.random.randint(0, 365, num_transactions)],
    'amount': np.random.lognormal(mean=6, sigma=1.5, size=num_transactions).round(2), # Realistic spend distribution
    'description': np.random.choice(['Service Fee', 'License Renewal', 'Consulting Hours', 'Hardware Purchase', 'Travel Expense', 'Subscription'], num_transactions),
    'status': np.random.choice(['posted', 'pending', 'disputed'], num_transactions, p=[0.9, 0.08, 0.02])
})

# Save to CSV
print("\nSaving CSV files...")
suppliers.to_csv(os.path.join(OUTPUT_DIR, 'suppliers.csv'), index=False)
budgets.to_csv(os.path.join(OUTPUT_DIR, 'budgets.csv'), index=False)
transactions.to_csv(os.path.join(OUTPUT_DIR, 'transactions.csv'), index=False)

print(f"\n[SUCCESS] Finance data generation complete!")
print(f"Suppliers: {len(suppliers):,}")
print(f"Budgets: {len(budgets):,}")
print(f"Transactions: {len(transactions):,}")
print(f"\nFiles created in: {OUTPUT_DIR}")
