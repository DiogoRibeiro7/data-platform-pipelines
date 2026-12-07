"""The synthetic ONS pay CSV of the lab's ``test_ons_pay_serving``.

``support.registry_fetch`` builds its payload from it. The definition is the lab's, unchanged.
"""

from __future__ import annotations

PAY_CSV = (
    "areacd,areanm,geography,indicator,period,observation,measure,unit,lci_95,uci_95,status,notes\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,"
    "2022-04-01,100,Pounds,£,90,110,,\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,"
    "2023-04-01,110,Pounds,£,100,120,,\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,2024-04-01,,Pounds,£,,,x,\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,"
    "2025-04-01,130,Pounds,£,120,140,,\n"
    "B001,Area B,Local Authority District,Gross median weekly pay,2022-04-01,200,Pounds,£,,,,\n"
    "B001,Area B,Local Authority District,Gross median weekly pay,2024-04-01,220,Pounds,£,,,,\n"
    "R001,Region A,Region,Gross median weekly pay,2023-04-01,500,Pounds,£,,,,\n"
)
