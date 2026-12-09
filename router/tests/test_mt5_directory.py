from types import SimpleNamespace as NS
import unittest

from router.mt5_directory import MT5Directory


class DirectoryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        class API:
            EnPumpModes=NS(PUMP_MODE_SYMBOLS=512)
            def __init__(self):self.login_reads=0;self.batches=[];self.symbol_groups=[]
            def Connect(self,*args):return True
            def Disconnect(self):pass
            def UserRequest(self,login):return NS(Login=login,Name='User '+str(login),Group='group-'+str(login),Rights=1) if login in (100,1001,1002,200) else None
            def UserLogins(self,group):self.login_reads+=1;return [100,1001,1002,200]
            def UserRequestByLogins(self,logins):self.batches.append(logins);return [self.UserRequest(login) for login in logins]
            def SymbolRequestArray(self,mask,group):
                self.symbol_groups.append(group)
                return [NS(Symbol='XAUUSD' if group=='group-100' else 'GOLD',Description='Gold',TradeMode=4),NS(Symbol='DISABLED',Description='',TradeMode=0)]
            def SymbolRequest(self,symbol,group):return NS(Symbol=symbol,ContractSize=100,VolumeMinExt=1000000,VolumeMaxExt=10000000000,VolumeStepExt=1000000,TickSize=0,Point=.01,Digits=2,CurrencyBase='XAU',CurrencyProfit='USD',TradeMode=4,ExecMode=2,FillFlags=1)
        self.directory=MT5Directory(NS(credentials=lambda kind:{'server':'fake','login':1,'password':'not-real'}),NS(ManagerAPI=API))

    async def asyncTearDown(self):await self.directory.close()

    async def test_empty_search_does_not_scan_accounts_and_prefix_is_bounded(self):
        result=await self.directory.options('accounts','')
        self.assertEqual(result['items'],[])
        self.assertEqual(self.directory.api.login_reads,0)
        exact=await self.directory.options('accounts','100',limit=2)
        self.assertEqual([row['value'] for row in exact['items']],['100'])
        self.assertEqual(self.directory.api.login_reads,0)
        result=await self.directory.options('accounts','100*',limit=2)
        self.assertEqual([row['value'] for row in result['items']],['100','1001'])
        self.assertEqual(result['matched'],3);self.assertTrue(result['has_more'])
        self.assertEqual(self.directory.api.batches,[[100,1001]])
        await self.directory.options('accounts','100*',limit=2)
        self.assertEqual(self.directory.api.login_reads,1)

    async def test_symbols_are_scoped_to_selected_user_group(self):
        a=await self.directory.options('symbols','',account='100')
        b=await self.directory.options('symbols','',account='200')
        self.assertEqual([row['value'] for row in a['items']],['XAUUSD'])
        self.assertEqual([row['value'] for row in b['items']],['GOLD'])
        self.assertEqual(self.directory.api.symbol_groups,['group-100','group-200'])

    async def test_verified_contract_lot_step_and_tick_fallback(self):
        result=await self.directory.spec('100','XAUUSD')
        self.assertEqual(result['contract_size'],'100')
        self.assertEqual(result['lot_step'],'0.01')
        self.assertEqual(result['price_tick'],'0.01')
        self.assertEqual(result['group'],'group-100')
