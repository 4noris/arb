"""Decimal hedge exposure and entry basis; never an inferred arbitrage profit."""
from decimal import Decimal,localcontext


def entry_math(legs,reports,specs):
    if any(report.get('status')!='filled' for report in reports):return None
    if any(not isinstance(spec,dict) or not spec.get('contract_size') for spec in specs):return None
    with localcontext() as ctx:
        ctx.prec=80
        units=[Decimal(report['filled_lots'])*Decimal(spec['contract_size']) for report,spec in zip(reports,specs)]
        if any(not unit.is_finite() or unit<=0 for unit in units):return None
        signed=[unit if leg.side=='buy' else -unit for unit,leg in zip(units,legs)]
        base=[spec.get('base_currency') for spec in specs]
        currencies=[spec.get('profit_currency') for spec in specs]
        comparable=bool(base[0]) and base[0]==base[1]
        balanced=comparable and sum(signed)==0 and legs[0].side!=legs[1].side
        basis=None
        if balanced and currencies[0] and currencies[0]==currencies[1]:
            prices=[Decimal(report['fill_price']) for report in reports]
            if all(price.is_finite() and price>0 for price in prices):
                basis=str(-sum(unit*price for unit,price in zip(signed,prices)))
        return {'signed_units':[str(unit) for unit in signed],
                'base_currency':base[0] if comparable else None,
                'residual_units':str(sum(signed)) if comparable else None,
                'hedge_ratio':str(units[1]/units[0]) if comparable else None,
                'entry_basis_cash':basis,'quote_currency':currencies[0] if basis is not None else None,
                'net_profit':None,'note':'Entry basis excludes costs and exit basis; different contracts retain basis risk.'}
