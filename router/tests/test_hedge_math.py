import unittest
from router.dual_trade import TradePair
from router.hedge_math import entry_math


class MathTests(unittest.TestCase):
    def test_normalizes_contracts_and_never_calls_entry_basis_profit(self):
        pair=TradePair(request_id='math_pair',legs=[dict(connection='a',account='1',symbol='SPOT',side='buy',lots='.01'),dict(connection='b',account='2',symbol='FUTURE',side='sell',lots='.02')])
        reports=[dict(status='filled',filled_lots='.01',fill_price='3640.25'),dict(status='filled',filled_lots='.02',fill_price='3665.95')]
        specs=[dict(contract_size='100',base_currency='XAU',profit_currency='USD'),dict(contract_size='50',base_currency='XAU',profit_currency='USD')]
        result=entry_math(pair.legs,reports,specs)
        self.assertEqual(result['residual_units'],'0.00')
        self.assertEqual(result['hedge_ratio'],'1')
        self.assertEqual(result['entry_basis_cash'],'25.7000')
        self.assertIsNone(result['net_profit'])
        specs[1]['base_currency']='OTHER'
        result=entry_math(pair.legs,reports,specs)
        self.assertIsNone(result['residual_units'])
        self.assertIsNone(result['entry_basis_cash'])
