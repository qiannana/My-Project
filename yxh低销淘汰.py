import pandas as pd
import re
import pymysql
import datetime
from clickhouse_driver import Client
from public_func.clickhouse.clickhouse_con import yibai_seasonal
# from datetime import timedelta
from dateutil import parser
import numpy as np
from math import ceil
import os
# from clickhouse_sqlalchemy import make_session
from sqlalchemy import create_engine
# import sys
# sys.path.append("D:\\pycharm\\pythonProject")
# from DUCKDB_GET import GetFromDuckdb

site_map = pd.DataFrame({'site': ['us', 'ca', 'mx', 'uk', 'de', 'fr', 'sp', 'it', 'nl', 'jp', 'au', 'in', 'ae', 'sg',
                                  'br', 'se', 'pl', 'tr', 'sa', 'be', 'ie'],
                         '站点': ['美国', '加拿大', '墨西哥', '英国', '德国', '法国', '西班牙', '意大利', '荷兰',
                                  '日本', '澳大利亚', '印度', '阿联酋', '新加坡', '巴西', '瑞典', '波兰', '土耳其',
                                  '沙特', '比利时', '爱尔兰'],
                         '区域': ['美国', '加拿大', '墨西哥', '英国', '欧洲', '欧洲', '欧洲', '欧洲', '欧洲',
                                  '日本', '澳大利亚', '印度', '阿联酋', '新加坡', '巴西', '欧洲', '欧洲', '欧洲',
                                  '沙特', '欧洲', '欧洲']})


# 取到货数据表：yibai_fba_freight_receipts
# def ybp(x):
#     client = Client(host='121.37.249.98', port='9001', user='xieqiang', password='xiefdGqiang_10d6s37',database='yxh_price_fba_sync')
#     data, columns = client.execute(x, columnar=True, with_column_types=True)
#     df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
#     return df

def ybp(x):
    client = Client(host='121.37.202.30', port='11644', user='209837', password='o03jRt3Pa_',database='yibai_dcm_base_sync')
    data, columns = client.execute(x, columnar=True, with_column_types=True)
    df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
    return df


# 取到货站点对应表：yibai_fba_fulfillment_center
def inventory():
    df = pd.read_csv(r"C:\Users\Administrator\Desktop\0403\yibai_fba_fulfillment_center_20260403.csv", encoding='UTF-8')
    return df

def read_ck(client, sql):
    data, columns = client.execute(sql, columnar=True, with_column_types=True)
    re = pd.DataFrame({col[0]: d for d, col in zip(data, columns)})
    return re

def account_group_fanou():
    group = pd.DataFrame({'group_name': ['YXH1组','YXH2组','YXH3组','YXH5组','YXH7组','YXH9组','YXH10组','YXH11组','YXH8组','YXH12组'],
                          'part': ['YXH销售一部', 'YXH销售一部', 'YXH销售一部', 'YXH销售二部', 'YXH销售二部',
                                   'YXH销售三部', 'YXH销售四部', 'YXH销售四部','YXH销售五部', 'YXH销售五部']})
    sql = f"""
    SELECT A.id as account_id,account_num,site,short_name,A.group_id,B.group_name
    FROM ym_system_kd_sync.yxh_amazon_account AS A,ym_system_kd_sync.yxh_amazon_group AS B
    where A.group_id=B.group_id
    """
    # account = create_engine("mysql+pymysql://209837:5CFFsrGxRm@139.159.188.220:12150/yibai_product_yxh").connect()
    # site = pd.read_sql(sql, account)
    site = yibai_seasonal.ck_select_to_df(sql)
    site = site.merge(group, on='group_name', how='left')
    site['site'] = site['site'].str.lower()
    site = site.merge(site_map, on='site', how='left')
    site['account_name'] = site['account_num'] + site['站点']
    site['account_name_eu'] = site['account_num'] + site['区域']
    site['account_id'] = site['account_id'].astype(int)
    site['account_name_eu'] = site['account_name_eu'].str.lower()
    site['站点_eu'] = site['区域']
    del site['区域']
    site = site.drop_duplicates()
    return site

# 取解绑表：yxh_product_kd_sync.yxh_amazon_sku_map
def ybpl(sql_template, params_dict):
    client = Client(host='139.159.244.34', port='9001', user='xieqiang', password='xiefdGqiang_10d6s37',database='yxh_product_kd_sync')
    data, columns = client.execute(sql_template, params_dict, columnar=True, with_column_types=True)
    df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
    return df

def liuliang_new1(x):
    conn = pymysql.Connect(host='139.159.188.220', user='yibai215320', password='gvZ%qjWU51d', database='yibai_product_yxh', port=19380)
    cursor = conn.cursor()
    cursor.execute(x)
    data = cursor.fetchall()
    columns = [t[0] for t in cursor.description]
    df = pd.DataFrame(data=data, columns=columns)
    cursor.close()
    conn.close()
    return df

# 取订单表数据：order
# def sqlorder(x):
#     conn = pymysql.Connect(host='121.37.228.71', user='yibai209837', password='vctgxHWZMg', database='yibai_dcm_order',port=9030)
#     cursor = conn.cursor()
#     cursor.execute(x)
#     data = cursor.fetchall()
#     columns = [t[0] for t in cursor.description]
#     df = pd.DataFrame(data=data, columns=columns)
#     cursor.close()
#     conn.close()
#     return df

def sqlorder(x):
    conn = pymysql.Connect(host='139.159.188.220', user='yibai215226', password='n8Nn*KtU7tEOT', database='yibai_dcm_order',port=19380)
    cursor = conn.cursor()
    cursor.execute(x)
    data = cursor.fetchall()
    columns = [t[0] for t in cursor.description]
    df = pd.DataFrame(data=data, columns=columns)
    cursor.close()
    conn.close()
    return df


# 取最新采购价：sku_new_price
def Plant(x):
    conn = pymysql.Connect(host='121.37.239.131', user='210249', password='itq15aqShD', database='plant_week',port=11950)
    cursor = conn.cursor()
    cursor.execute(x)
    data = cursor.fetchall()
    columns = [t[0] for t in cursor.description]
    df = pd.DataFrame(data=data, columns=columns)
    cursor.close()
    conn.close()
    return df

# 取出中文字符
def chinesesplit(charaa):
    return "".join(i for i in charaa if ord(i) >= 256)

# 查看account_group处理结果表
df = account_group_fanou()
df.head()

# 取到货表数据并处理
def get_redata(today):
    # 取到货数据：到货时间<today
    sql = f""" SELECT DISTINCT `account_id`, `sku`, `fnsku`,`fulfillment_center_id`, MIN(DATE(`received_date`)) AS `received_date` 
        FROM yxh_price_fba_sync.yxh_fba_freight_receipts_new 
        WHERE `quantity` > 0 
        GROUP BY `account_id`, `sku`, `fnsku`, `quantity` ,`fulfillment_center_id`
        ORDER BY `received_date`"""
    df = ybp(sql)
    # df = yxhfba(sql)
    df["received_date"] = pd.to_datetime(df["received_date"])
    today = pd.Timestamp(today)
    df = df[df["received_date"] <= today]
    # 取到货站点数据
    country = inventory()
    country['site'].replace("中东", '阿联酋', regex=True, inplace=True)
    # 匹配到货站点
    dfnew = df.merge(country, on='fulfillment_center_id', how='left')
    # 站点泛欧处理
    site = account_group_fanou()
    site['account_num'] = site["account_num"].str.lower()
    site = site[['account_id', 'account_num']]
    # 匹配acount_num
    dfnew = dfnew.merge(site, on="account_id", how='left')
    dfnew["account_name_eu"] = dfnew["account_num"] + dfnew["site"]
    amazon_site_eu = ["德国", "法国", "意大利", "西班牙", "荷兰", "瑞典", "波兰", '土耳其', '比利时','爱尔兰']
    dfnew.loc[dfnew['site'].isin(amazon_site_eu), 'account_name_eu'] = dfnew['account_num'] + '欧洲'
    dfnew = dfnew[['sku', 'fnsku', 'account_name_eu', 'received_date']].drop_duplicates()
    # 将站点恢复成单站点
    site = account_group_fanou()
    site = site[['account_id', 'account_name_eu', '站点', '站点_eu']].drop_duplicates()
    dfnew = dfnew.merge(site, on='account_name_eu', how='left')
    return dfnew

today = datetime.date(2026,7,1)
# 取到货表首次到货签收时间（received_date）在180天以前且数量>0的链接
data = get_redata(today)

# 取ASIN信息
# def ybpl(sql_template, params_dict):
#     client = Client(host='121.37.249.98', port='9001', user='xieqiang', password='xiefdGqiang_10d6s37',database='yxh_product_kd_sync')
#     data, columns = client.execute(sql_template, params_dict, columnar=True, with_column_types=True)
#     df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
#     return df

def ybpl(sql_template, params_dict):
    client = Client(host='121.37.202.30', port='11644', user='209837', password='o03jRt3Pa_',database='yxh_product_kd_sync')
    data, columns = client.execute(sql_template, params_dict, columnar=True, with_column_types=True)
    df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
    return df

# 到货表中的seller_sku全部取出来
seller_sku_list = tuple(data['sku'].drop_duplicates().tolist())  # 这是你的seller_sku_list
params_dict = {'seller_sku_list': seller_sku_list}  # 用字典来保存参数

# 取出到货表数据中所有seller_sku对应的asin
sql_template = """
    SELECT DISTINCT `account_id`,`seller_sku`,`asin1` AS "asin" ,`add_delete`
    FROM yxh_product_kd_sync.yxh_amazon_listing_alls
    WHERE `seller_sku` IN %(seller_sku_list)s
    AND `fulfillment_channel` = 'AMA'
"""  # 使用命名占位符 :seller_sku_list 来代替后面的参数

batch_size = 5000  # 可以根据实际情况调整
seller_sku_batches = [seller_sku_list[i:i + batch_size] for i in range(0, len(seller_sku_list), batch_size)]

asin_list = []
for batch in seller_sku_batches:
    params_dict_batch = {'seller_sku_list': batch}
    asin_batch = ybpl(sql_template, params_dict_batch)
    asin_list.append(asin_batch)

adata = pd.concat(asin_list, ignore_index=True)  # 合并结果数据

adata['add_delete'].unique()

# 排序：将取值为空或者None的数据排在前面，取值为del与1的数据排在后面
delete = {'':1,'del':2}
adata.sort_values(by=['add_delete'],key=lambda x:x.map(delete),inplace=True)

# 删除重复链接：保留取值为空或None的数据，删除状态的del或1的
adata.drop_duplicates(subset=["account_id","seller_sku","asin"], keep='first', inplace=True)

# 匹配asin字段：以account_id, seller_sku为主键
data = data.merge(adata[['account_id','seller_sku','asin']],left_on = ['account_id','sku'],right_on = ['account_id','seller_sku'],how = 'left')

# 取出asin不为空的数据
data = data[~data['asin'].isna()]

# 存储数据: 到货数据表中首次到货时间在180天以前且quantity>0的链接
data.rename(inplace=True,columns={'asin': "ASIN"})
data.to_csv(r"C:\Users\Administrator\Desktop\0703\data.csv", index=False)
data.drop_duplicates(subset=['站点_eu', 'ASIN']).shape

# 取订单表数据：站点+ASIN维度-FBA+FBM的销量（下面一样）-武
def get_sale(today):
    sqlorder1 = f""" 
     select DISTINCT
               b.id,
               d.other_shop_id  as account_id,
               a.order_id ,
               a.purchase_time as payment_time,
               a.currency,
               b.seller_sku,
              b.asinval as asin ,
              c.sku,
              IF(b.quantity = 0,b.quantity_old,b.quantity) as sale,
              c.quantity,
              b.total_price
        from dcm_order a
        left join dcm_order_detail b   on a.order_id=b.order_id
        left join dcm_order_sku c on   b.id = c.order_detail_id
        left join yibai_dcm_base.dcm_shop_binding d on a.account_id = d.shop_id
        where a.platform_code = 'DMSAmazon'
        AND date(a.purchase_time) > '{today}'
        AND date(a.purchase_time)<= DATE_ADD('{today}',interval 1 month)
        AND a.order_status !=40
        AND a.platform_status != 'Canceled'
        AND a.shop_id in (425)
        AND a.payment_status = 1
        AND a.is_abnormal = 0
        AND a.is_intercept = 0
        AND a.refund_status = 0
        AND a.total_price != 0
    """
    order = sqlorder(sqlorder1)
    site = account_group_fanou()
    order['account_id'].fillna(0, inplace=True)
    order['account_id'] = order['account_id'].astype(int)
    site = site[['account_id', '站点_eu']].drop_duplicates()
    order = order.merge(site, on='account_id', how='left')

    # 取汇率，计算销售额
    # con = 'mysql+pymysql://yibai210249:AhDPCvo7j3@121.37.228.71:9030'
    # sql = f'''SELECT * FROM yibai_system.`yibai_currency_rate`'''
    sql = f'''SELECT * FROM yibai_system_kd_sync.`yibai_currency_rate`'''
    currency_rate = yibai_seasonal.ck_select_to_df(sql)

    today_date = datetime.datetime.today()
    today_month = today_date.month
    today_year = today_date.year
    if today_month < 10:
        rate_month = int(str(today_year) + "0" + str(today_month))
    else:
        rate_month = int(str(today_year) + str(today_month))

    currency_rate = currency_rate[
        (currency_rate["to_currency_code"] == 'USD') & (currency_rate["rate_month"] == rate_month)]
    currency_rate.drop_duplicates("from_currency_code", inplace=True)

    order1 = order.merge(currency_rate[["from_currency_code", "rate"]], how="left", left_on="currency",right_on="from_currency_code")
    order1["rate"] = order1["rate"].fillna(1)
    order1["total_price"] = order1["total_price"].astype(float)
    order1['rate'] = order1['rate'].astype(float)
    order1["销售额(美元)"] = order1["total_price"] * order1["rate"]
    order1["售价"] = order1["total_price"] * order1["rate"]
    order1["销量"] = order1["sale"]

    # 匹配最新采购价，计算销库金额
    sqlprice = 'select sku_new_price.sku "erp_sku",sku_new_price.`最新采购价` from plant_week.sku_new_price'
    price = Plant(sqlprice)

    price['erp_sku'] = price['erp_sku'].astype(str)
    order1['sku'] = order1['sku'].astype(str)
    order3 = order1.merge(price, how='left', left_on='sku', right_on='erp_sku')
    order3["销库金额"] = order3["quantity"] * order3["最新采购价"].astype(float)

    order3 = order3.groupby(['站点_eu', 'asin']).agg({"销库金额": 'sum'}).reset_index()
    order1 = order1.groupby(['站点_eu', 'asin']).agg({"销量": 'sum', "销售额(美元)": 'sum'}).reset_index()
    order4 = order1.merge(order3, on=['站点_eu', 'asin'], how='left')

    return order4

# 取近12个月订单表中price>0数据
start_date = pd.to_datetime("2025-07-01")
end_date = pd.to_datetime("2026-07-01")
date_range = pd.date_range(start_date, end_date, freq='M')

# 搭建最终所需数据的模版
data1 = data[['站点_eu','ASIN']].copy()
data1.loc[:,"最大月销量"]=0
data1.loc[:,"最大月销售额"]=0
data1.loc[:,"最大月销库金额"]=0

# 按月计算站点+ASIN维度的月销量、月销售额以及月销库金额，并更新最大月销量、最大月销售额以及最大月销库金额数据
for date in date_range:
    today = date.strftime("%Y-%m-%d")
    # 取销量数据
    result = get_sale(today)
    # 匹配销量、月销售额以及销库金额
    data1 = data1.merge(result, left_on=['站点_eu', 'ASIN'], right_on=['站点_eu', 'asin'], how='left')

    # 计算最大月销量、最大月销售额以及最大月销库金额
    data1.loc[data1["最大月销量"] <= data1["销量"], "最大月销量"] = data1["销量"]
    data1.loc[data1["最大月销量"] <= data1["销量"], "最大月销售额"] = data1["销售额(美元)"]
    data1.loc[data1["最大月销量"] <= data1["销量"], "最大月销库金额"] = data1["销库金额"]

    data1.drop('asin', axis=1, inplace=True)
    data1.drop('销量', axis=1, inplace=True)
    data1.drop('销售额(美元)', axis=1, inplace=True)
    data1.drop('销库金额', axis=1, inplace=True)
    print(today)

data1.drop_duplicates(['站点_eu', 'ASIN'], inplace=True)

data1 = data1.fillna(0)
data1 = data1[data1['最大月销量']<=3]

data1.to_csv(r'C:\Users\Administrator\Desktop\0703\2025年12月以前首次上架链接以asin取销量小于等于3的部分_yxh.csv', index=False)

data1[data1['ASIN'].isna()]

sdata = data[['站点_eu','ASIN','seller_sku']].drop_duplicates()

# 计算站点+sellersku维度的销量：近12个月
def get_sale_seller(today):
    sqlorder1 = f"""
    select DISTINCT
               b.id,
               d.other_shop_id  as account_id,
               a.order_id ,
               a.purchase_time as payment_time,
               a.currency,
               b.seller_sku,
              b.asinval as asin ,
              c.sku,
              IF(b.quantity = 0,b.quantity_old,b.quantity) as sale,
              c.quantity,
              b.total_price as sale_price,
              b.total_price
        from dcm_order a
        left join dcm_order_detail b   on a.order_id=b.order_id
        left join dcm_order_sku c on   b.id=c.order_detail_id
        left join yibai_dcm_base.dcm_shop_binding d on a.account_id = d.shop_id
        where a.platform_code = 'DMSAmazon'
        AND date(a.purchase_time) > '{today}'
        AND date(a.purchase_time)< DATE_ADD('{today}',interval 1 month)
        AND a.order_status !=40
        AND a.platform_status != 'Canceled'
        AND a.shop_id in (425)
        AND a.payment_status = 1
        AND a.is_abnormal = 0
        AND a.is_intercept = 0
        AND a.refund_status = 0
        AND a.total_price != 0
    """
    order = sqlorder(sqlorder1)

    # 匹配泛欧后的站点
    site = account_group_fanou()
    order['account_id'].fillna(0, inplace=True)
    order['account_id'] = order['account_id'].astype(int)
    site = site[['account_id', '站点_eu']].drop_duplicates()
    order = order.merge(site, on='account_id', how='left')

    # 取汇率数据
    con = 'mysql+pymysql://yibai210249:AhDPCvo7j3@121.37.228.71:9030'
    # sql = f'''SELECT * FROM yibai_system.`yibai_currency_rate`'''
    # currency_rate = pd.read_sql(sql, con)

    sql = f'''SELECT * FROM yibai_system_kd_sync.`yibai_currency_rate`'''
    currency_rate = yibai_seasonal.ck_select_to_df(sql)

    # 处理日期格式：XXXX-XX
    today_date = datetime.datetime.today()
    today_month = today_date.month
    today_year = today_date.year
    if today_month < 10:
        rate_month = int(str(today_year) + "0" + str(today_month))
    else:
        rate_month = int(str(today_year) + str(today_month))

    currency_rate = currency_rate[(currency_rate["to_currency_code"] == 'USD') & (currency_rate["rate_month"] == rate_month)]
    currency_rate.drop_duplicates("from_currency_code", inplace=True)

    # 匹配汇率
    order1 = order.merge(currency_rate[["from_currency_code", "rate"]], how="left", left_on="currency",right_on="from_currency_code")
    order1["rate"] = order1["rate"].fillna(1)

    order1['rate'] = order1['rate'].astype(float)
    order1['sale_price'] = order1['sale_price'].astype(float)
    order1["total_price"] = order1["total_price"].astype(float)

    order1["销售额(美元)"] = order1["total_price"] * order1["rate"]
    order1["售价"] = order1["sale_price"] * order1["rate"]
    order1["销量"] = order1["sale"]

    # 获取最新采购价数据
    sqlprice = 'select sku_new_price.sku "erp_sku",sku_new_price.`最新采购价` from plant_week.sku_new_price'
    price = Plant(sqlprice)

    price['erp_sku'] = price['erp_sku'].astype(str)
    order1['sku'] = order1['sku'].astype(str)

    # 匹配最新采购价
    order3 = order1.merge(price, how='left', left_on='sku', right_on='erp_sku')
    order3["销库金额"] = order3["quantity"] * order3["最新采购价"].astype(float)

    # 计算站点+seller_sku维度的销库金额、销量、销售额
    order3 = order3.groupby(['站点_eu', 'seller_sku']).agg({"销库金额": 'sum'}).reset_index()
    order1 = order1.groupby(['站点_eu', 'seller_sku']).agg({"销量": 'sum', "销售额(美元)": 'sum'}).reset_index()

    # 匹配销库金额、销量、销售额
    order4 = order1.merge(order3, on=['站点_eu', 'seller_sku'], how='left')
    return order4

# 取近12个月订单表中price>0数据
start_date = pd.to_datetime("2025-07-01")
end_date = pd.to_datetime("2026-07-01")
date_range = pd.date_range(start_date, end_date, freq='M')

# 匹配站点+ASIN维度计算出的最大月销量、最大月销售额以及最大月销库金额
data2 = data1.merge(sdata,on = ['站点_eu','ASIN'], how = 'left')
data2.loc[:,"最大月销量_sellersku"]=0
data2.loc[:,"最大月销售额_sellersku"]=0
data2.loc[:,"最大月销库金额_sellersku"]=0

data2.isnull().sum()

# 计算站点+sellersku维度的最大月销量、最大月销售额、最大销库金额
# 只记录12个月中月销量最大的月份的数据
for date in date_range:
    today = date.strftime("%Y-%m-%d")
    result = get_sale_seller(today)
    data2 = data2.merge(result,on = ['站点_eu','seller_sku'],how = 'left')
    data2.loc[data2["最大月销量_sellersku"]<=data2["销量"],"最大月销量_sellersku"]=data2["销量"]
    data2.loc[data2["最大月销量_sellersku"]<=data2["销量"],"最大月销售额_sellersku"]=data2["销售额(美元)"]
    data2.loc[data2["最大月销量_sellersku"]<=data2["销量"],"最大月销库金额_sellersku"]=data2["销库金额"]
    data2.drop('销量', axis=1, inplace=True)
    data2.drop('销售额(美元)', axis=1, inplace=True)
    data2.drop('销库金额', axis=1, inplace=True)
    print(today)

# 计算站点+ASIN的 sellersku维度的 最大月销量、最大月销售额、最大月销库金额
data3 = data2.groupby(["站点_eu","ASIN"]).agg({"最大月销量_sellersku": 'sum',"最大月销售额_sellersku": 'sum',"最大月销库金额_sellersku": 'sum'}).reset_index()

# 匹配sellersku维度下的 最大月销量、最大月销售额、最大月销库金额
data4 = data1.merge(data3,on = ['站点_eu','ASIN'],how = 'left')

data4.to_csv(r'C:\Users\Administrator\Desktop\0703\2025年12月以前首次上架链接以asin取sellersku维度销量_yxh.csv', index=False)

data4.loc[:,'最大月销量新']=data4['最大月销量']
data4.loc[data4['最大月销量']<=data4['最大月销量_sellersku'],'最大月销量新']=data4['最大月销量_sellersku']

data4.loc[:,'最大月销售额新']=data4['最大月销售额']
data4.loc[data4['最大月销量']<=data4['最大月销量_sellersku'],'最大月销售额新']=data4['最大月销售额_sellersku']

data4.loc[:,'最大月销库金额新']=data4['最大月销库金额']
data4.loc[data4['最大月销量']<=data4['最大月销量_sellersku'],'最大月销库金额新']=data4['最大月销库金额_sellersku']

# 取出最大月销量<3的链接
data4 = data4[data4['最大月销量新']<=3]
data4 = data4[['站点_eu','ASIN','最大月销量新','最大月销售额新','最大月销库金额新']].drop_duplicates()

data4.to_csv(r'C:\Users\Administrator\Desktop\0703\2025年12月以前首次上架且销量小于等于3的链接_yxh.csv', index=False)

# 取ASIN数据及链接状态
# def ybpl(sql_template, params_dict):
#     client = Client(host='121.37.249.98', port='9001', user='xieqiang', password='xiefdGqiang_10d6s37',database='yxh_product_kd_sync')
#     data, columns = client.execute(sql_template, params_dict, columnar=True, with_column_types=True)
#     df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
#     return df

def ybpl(sql_template, params_dict):
    client = Client(host = '121.37.202.30',port = '11644',user='209837',password='o03jRt3Pa_',database='yxh_product_kd_sync')
    data, columns = client.execute(sql_template, params_dict, columnar=True, with_column_types=True)
    df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
    return df


asin_list = tuple(data4['ASIN'].drop_duplicates().tolist())  # 这是你的asin_list
params_dict = {'asin_list': asin_list}  # 用字典来保存参数

sql_template = """
    SELECT DISTINCT `account_id`,`seller_sku`,`asin1` AS "asin" ,`add_delete`
    FROM yxh_product_kd_sync.yxh_amazon_listing_alls x
    WHERE `fulfillment_channel` = 'AMA'
    AND `seller_sku` != '#N/A'
    AND `asin1` IN %(asin_list)s
"""  # 使用命名占位符 :asin_list 来代替后面的参数


batch_size = 3000  # 可以根据实际情况调整
asin_batches = [asin_list[i:i + batch_size] for i in range(0, len(asin_list), batch_size)]

asin_list = []
for batch in asin_batches:
    params_dict_batch = {'asin_list': batch}
    asin_batch = ybpl(sql_template, params_dict_batch)
    asin_list.append(asin_batch)

sdata = pd.concat(asin_list, ignore_index=True)  # 合并结果数据
sdata.rename(inplace=True, columns={"asin": "ASIN"})

site = account_group_fanou()
site = site[['account_id','account_name','account_name_eu','站点','站点_eu']]

# ASIN数据匹配站点
sdata1 = sdata.merge(site,on = 'account_id',how='left')

# 映射后排序，将欧洲国家按照 德法西意荷瑞波土比的方式排序-- 亿迈是法西意德
country={'美国':1,'意大利':3,'西班牙':2,'法国':1,'德国':4,'英国':1,'日本':1,'加拿大':1,'墨西哥':1,'澳大利亚':1,
         '印度':1,'阿联酋':1,'新加坡':1,'荷兰':5,'巴西':1,'沙特':1,'瑞典':6,'波兰':7,'土耳其':8,'比利时':9,'爱尔兰':10}
sdata1.sort_values(by=['站点'],key=lambda x:x.map(country),inplace=True)

# 映射后排序，将ASIN按照【空 None > del 1】的顺序排序
delete = {'':1,'del':2,'1':2,None:1}
sdata1.sort_values(by=['add_delete'],key=lambda x:x.map(delete),inplace=True)

# 去除重复数据，只保留排序第一的数据
sdata1.drop_duplicates(subset=["account_id","seller_sku","ASIN"], keep='first', inplace=True)

# 将ASIN数据匹配到低销数据上
data5 = data4.merge(sdata1, on = ['站点_eu','ASIN'], how = 'left')

# 查看是否存在空值数据
data5[data5['seller_sku'].isnull()]

# 只保留seller_sku不为空值的数据
data5 = data5[data5['seller_sku'].notnull()]

# 获取解绑表数据：匹配sku字段
seller_sku_list = tuple(data5['seller_sku'].drop_duplicates().tolist())  # 这是你的seller_sku_list
params_dict = {'seller_sku_list': seller_sku_list}  # 用字典来保存参数

sql_template = """
    SELECT x.account_name,x.seller_sku,x.sku
    FROM yxh_product_kd_sync.yxh_amazon_sku_map x
    WHERE `seller_sku` IN %(seller_sku_list)s
"""  # 使用命名占位符 :seller_sku_list 来代替后面的参数

batch_size = 5000  # 可以根据实际情况调整
seller_sku_batches = [seller_sku_list[i:i+batch_size] for i in range(0, len(seller_sku_list), batch_size)]

asin_list = []
for batch in seller_sku_batches:
    params_dict_batch = {'seller_sku_list': batch}
    asin_batch = ybpl(sql_template, params_dict_batch)
    asin_list.append(asin_batch)

# 合并结果数据
jiebang = pd.concat(asin_list, ignore_index=True)

# account_name泛欧处理
jiebang['account_name_eu'] = jiebang['account_name'].replace("站", '', regex=True)
jiebang['account_name_eu'].replace("德国|法国|意大利|西班牙|荷兰|瑞典|波兰|土耳其|比利时|爱尔兰", '欧洲', regex=True, inplace=True)
jiebang['account_name_eu'] = jiebang['account_name_eu'].str.lower()

# 部分sku数据存储格式为：JM08344-01+JM08344-02+JM08344-03
# 将sku列以+为标识分裂开，并爆炸为多条
jiebang = jiebang.assign(sku=jiebang['sku'].str.split('+')).explode('sku')

# 部分sku存储格式为：GY00635-06*2
# 对于包含*的sku数据，只取*前的erp_sku标识
jiebang['erp_sku'] = jiebang['sku'].apply(lambda x: x.split("*")[0] if "*" in x else x)
# 对于包含*的sku数据，只取*前的数据，为erp_sku的数量
jiebang['sku_quantity'] = jiebang['sku'].apply(lambda x: x.split("*")[1] if "*" in x else 1)

# 去重重复数据
jiebang = jiebang.drop_duplicates(['account_name_eu','seller_sku','erp_sku'])

jiebang['account_name_eu'].replace("中东", '阿联酋', regex=True, inplace=True)

jiebang1 = jiebang[['account_name_eu','seller_sku','erp_sku']].copy()
jiebang1['sku'] = jiebang1['erp_sku']
jiebang1 = jiebang1[['account_name_eu','seller_sku','sku']].drop_duplicates()

# 低销链接匹配sku数据
data5 = data5.merge(jiebang1,on = ['account_name_eu','seller_sku'],how = 'left')

# 只保留sku不为空的数据
data5 = data5[data5['sku'].notnull()]

data5.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了sku数据的链接_yxh.csv', index=False)

data5 = data5[~data5['sku'].isna()]

# 流量数据迁库到新数仓，最新流量时间为2024-06-16
# def liuliang_new(x):
#     conn = pymysql.Connect(host='121.37.228.71', user='yibai209838', password='D6r1t8yKw0', database='yibai_product_yxh', port=9030)
#     cursor = conn.cursor()
#     cursor.execute(x)
#     data = cursor.fetchall()
#     columns = [t[0] for t in cursor.description]
#     df = pd.DataFrame(data=data, columns=columns)
#     cursor.close()
#     conn.close()
#     return df

def liuliang_new(x):
    conn = pymysql.Connect(host='139.159.188.220', user='yibai215226', password='n8Nn*KtU7tEOT', database='yibai_product_yxh', port=19380)
    cursor = conn.cursor()
    cursor.execute(x)
    data = cursor.fetchall()
    columns = [t[0] for t in cursor.description]
    df = pd.DataFrame(data=data, columns=columns)
    cursor.close()
    conn.close()
    return df


asinlist = tuple(data5['ASIN'].drop_duplicates().tolist())
batch_size = 5000  # 设置每批查询的childAsin数量
total_count = len(asinlist)
batch_count = (total_count - 1) // batch_size + 1  # 计算需要分成多少批

all_data = []  # 用于存储所有批次查询的结果

for i in range(batch_count):
    # 获取当前批次的childAsin列表
    start = i * batch_size
    end = min((i + 1) * batch_size, total_count)
    batch_asinlist = asinlist[start:end]

    # 拉取流量数据，每月需调整日期
    # 获取近60天的流量数据
    sql3 = f'''WITH df AS (
                    SELECT account_id,childAsin as asin, date(starttime) as starttime, sessions
                    FROM yibai_product_yxh.yibai_amazon_traffic_br_by_asin_day
                    WHERE date(starttime)>=date_sub('2026-07-01',interval 60 day)
                    ),
                    dff AS (
                    SELECT account_id ,asin , SUM(sessions) as sessions
                    FROM df
                    GROUP BY account_id, asin
                    )
                    SELECT account_id , asin , sessions
                    FROM dff
                    WHERE asin in {batch_asinlist}'''  # 构建当前批次的SQL查询语句

    batch_data = liuliang_new(sql3)  # 执行当前批次的查询
    all_data.append(batch_data)  # 将当前批次的结果添加到all_data列表中

session1 = pd.concat(all_data, ignore_index=True)  # 将所有批次的结果合并成一个DataFrame
print(session1.info())

all_data = []  # 用于存储所有批次查询的结果

for i in range(batch_count):
    # 获取当前批次的childAsin列表
    start = i * batch_size
    end = min((i + 1) * batch_size, total_count)
    batch_asinlist = asinlist[start:end]

    # 拉取流量数据，需要每次更新日期数据
    sql2 = f'''WITH df AS (
                    SELECT account_id,childAsin as asin, date(starttime) as starttime, sessions
                    FROM yibai_product_yxh.yibai_amazon_traffic_br_by_asin_sku_day
                    WHERE date(starttime)>=date_sub('2026-07-01',interval 60 day)
                    ),
                    dff AS (
                    SELECT account_id ,asin , SUM(sessions) as sessions, starttime
                    FROM df
                    GROUP BY account_id ,asin, starttime
                    )
                    SELECT account_id ,asin , sessions
                    FROM dff
                    WHERE asin in {batch_asinlist}'''  # 构建当前批次的SQL查询语句

    batch_data = liuliang_new(sql2)  # 执行当前批次的查询
    all_data.append(batch_data)  # 将当前批次的结果添加到all_data列表中
session2 = pd.concat(all_data, ignore_index=True)  # 将所有批次的结果合并成一个DataFrame
print(session2.info())

# 合并两张流量表的数据
session = pd.concat([session1,session2])

site = account_group_fanou()
site = site[['account_id','站点','站点_eu']]

# 匹配站点数据
session = session.merge(site,on = 'account_id',how = 'left')
# 按照流量大小排序，降序排
session.sort_values(by="sessions", ascending=False, inplace=True)

# 去重，保留流量的最大值
session = session.drop_duplicates(['account_id','asin'], keep='first')
# 统计站点+ASIN维度的流量数据
session = session.groupby(['站点_eu','asin']).agg({'sessions':'sum'}).reset_index()

session['站点_eu'].unique()

# 为低销链接匹配上流量数据
data6 = data5.merge(session, left_on = ['站点_eu','ASIN'], right_on = ['站点_eu','asin'],how  = 'left')
del data6['asin']

# 查看空值数据
data6[data6['sessions'].isna()]

data6.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了流量数据的链接_yxh.csv', index=False)

# 取税号数据
def read_ck(client, sql):
    data, columns = client.execute(sql, columnar=True, with_column_types=True)
    re = pd.DataFrame({col[0]: d for d, col in zip(data, columns)})
    return re
con = Client(host='121.37.202.30', port='11644', user='209837', password='o03jRt3Pa_',database='yibai_dcm_base_sync')
sql = f"""SELECT y.other_shop_id as account_id,x.tax_type
FROM yibai_dcm_base_sync.dcm_shop_info x
left join yibai_dcm_base_sync.dcm_shop_binding y on x.shop_id = y.shop_id
where x.is_del = 10
and y.distributor_id in (425)
and y.platform_code = 'DMSAmazon' """
rcf= read_ck(con,sql)

rcf['tax_type'].value_counts()

rcf['tax_type'] = rcf['tax_type'].astype(int)
rcf['税号'] = ''
rcf.loc[rcf['tax_type'] == 1,'税号'] = '企业税'
rcf.loc[rcf['tax_type'] == 2,'税号'] = '个人税'

rcf['税号'].value_counts()

data6['account_id'] = data6['account_id'].astype(int)
rcf['account_id'] = rcf['account_id'].astype(int)

# 匹配税号数据
data6 = data6.merge(rcf, on = 'account_id', how = 'left')
print(data6['税号'].value_counts())

# 处理定价比
# sql = f'''
#         SELECT distinct sku, site, tax_id as `税号`,
#                 fba_express_pricing_fbm_pricing_revision as `FBA快运定价/FBM定价_修正` ,
#                 fba_slow_shipping_pricing_fbm_pricing_revision as `FBA慢运定价/FBM定价_修正`
#         FROM yibai_product.pricing_ratio_to_center x
#         '''
# con = 'mysql+pymysql://yibai213729:E3i3LexCZX@121.37.228.71:9030'
# rate=pd.read_sql(sql,con)
#
# rate['site'].unique()
#
# rate.rename(columns={'site':'站点_eu','tax_number':'税号'},inplace=True)

# 调价表
def tiaojia(x):
    client = Client(host='124.71.34.226', port=11724,user='215226', password='WR132W*wQ5n', database='yibai_fba')
    data, columns = client.execute(x, columnar=True, with_column_types=True)
    df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
    return df

sql = f'''
        SELECT distinct sku,`站点`,`税号`,`FBA快运定价/FBM定价_修正`,`FBA慢运定价/FBM定价_修正`
        FROM support_document.pricing_ratio_to_center
        '''
rate=tiaojia(sql)
rate['站点'].unique()
rate.rename(columns={'站点':'站点_eu','FBA快运定价_FBM定价_修正':'FBA快运定价/FBM定价_修正','FBA慢运定价_FBM定价_修正':'FBA慢运定价/FBM定价_修正'},inplace=True)

rate['站点_eu'].replace("中东", '阿联酋', regex=True, inplace=True)
rate['站点_eu'].replace("德国", '欧洲', regex=True, inplace=True)
rate['税号']=rate['税号'].astype(str)
rate['税号'].replace("本土企业税", '企业税', regex=True, inplace=True)
rate['sku']=rate['sku'].astype(str)
rate['定价比'] = ''

# 英欧美加墨澳大利亚取海运
rate.loc[rate['站点_eu'] == '英国','定价比'] = rate.loc[rate['站点_eu'] == '英国','FBA慢运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '欧洲','定价比'] = rate.loc[rate['站点_eu'] == '欧洲','FBA慢运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '美国','定价比'] = rate.loc[rate['站点_eu'] == '美国','FBA慢运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '加拿大','定价比'] = rate.loc[rate['站点_eu'] == '加拿大','FBA慢运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '墨西哥','定价比'] = rate.loc[rate['站点_eu'] == '墨西哥','FBA慢运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '澳大利亚','定价比'] = rate.loc[rate['站点_eu'] == '澳大利亚','FBA慢运定价/FBM定价_修正']
# 日本沙特新加坡阿联酋印度巴西取空运
rate.loc[rate['站点_eu'] == '日本','定价比'] = rate.loc[rate['站点_eu'] == '日本','FBA快运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '沙特','定价比'] = rate.loc[rate['站点_eu'] == '沙特','FBA快运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '新加坡','定价比'] = rate.loc[rate['站点_eu'] == '新加坡','FBA快运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '阿联酋','定价比'] = rate.loc[rate['站点_eu'] == '阿联酋','FBA快运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '印度','定价比'] = rate.loc[rate['站点_eu'] == '印度','FBA快运定价/FBM定价_修正']
rate.loc[rate['站点_eu'] == '巴西','定价比'] = rate.loc[rate['站点_eu'] == '巴西','FBA快运定价/FBM定价_修正']

rate['税号'].value_counts()

rate.loc[((rate['税号']!='企业税') & (rate['税号']!='个人税')),'税号'] = ''
rate['税号'].value_counts()

data6['sku'] = data6['sku'].astype(str)
data6['税号'] = data6['税号'].astype(str)

# 匹配fba定价比数据
data6 = data6.merge(rate,on = ['站点_eu','sku','税号'],how = 'left')

data6[data6['定价比'].isna()]

data6.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了定价比数据的链接_yxh.csv', index=False)

# 匹配分销的产品状态和货源状态

def ybp(x):
    client = Client(host='121.37.202.30', port='11644', user='215226', password='gQCS%C9Xde',database='yibai_dcm_base_sync')
    data, columns = client.execute(x, columnar=True, with_column_types=True)
    df = pd.DataFrame({re.sub(r'\W', '_', col[0]): d for d, col in zip(data, columns)})
    return df

def product_status(df):
    df['sku'].replace('\t', '', inplace=True)
    df['sku'] = df['sku'].astype(str)
    status = f"""SELECT DISTINCT  x.sku,
                    case dcm_status
                         when 11 then '停售'
                         when 9 then '在售'
                    else '未知' end  as `产品状态`,
                    case resource_type when 1 then '正常'
                       when 2 then '停产'
                       when 3 then '断货'
                       when 0 then '未知'
                       when 10 then '起订量不足'
                       else '无' end as `货源状态`
                FROM yibai_dcm_base_sync.dcm_product x
                where is_del != 1
                """
    # conn1 = create_engine("mysql+pymysql://yibai209838:D6r1t8yKw0@121.37.228.71:9030/yibai_dcm_base").connect()
    # df_status = pd.read_sql(status, con=conn1)
    df_status = ybp(status)
    df = pd.merge(df, df_status, on='sku', how='left')
    return df

data6 =product_status(data6)
data6['产品状态'].fillna('其他',inplace=True)
data6['货源状态'].fillna('其他',inplace=True)

print(data6['产品状态'].value_counts())
print(data6['货源状态'].value_counts())

# 将'货源状态是否正常'、'产品状态是否正常'、'近30天流量是否大于0'和'定价比是否小于1.8'列的数据类型转换为数值类型（例如，0表示否，1表示是）

# 创建货源状态是否正常的列
def is_source_status_normal(status):
    if status == '停产' or status == '断货':
        return '否'
    else:
        return '是'

data6['货源状态是否正常'] = data6['货源状态'].apply(is_source_status_normal)

# 创建产品状态是否正常的列
def is_product_status_normal(status):
    if status == '停售':
        return '否'
    else:
        return '是'

data6['产品状态是否正常'] = data6['产品状态'].apply(is_product_status_normal)

data6['定价比'] = data6['定价比'].astype(float)
data6['近30天流量是否大于0'] = data6['sessions'].apply(lambda x: '是' if x > 0 else '否')  # 30流量？
data6['定价比是否小于1.8'] = data6['定价比'].apply(lambda x: '是' if x < 1.8 else '否')

data6.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配各种状态的低销链接_yxh.csv', index=False)

# 取近一个月的销售额、销库金额, 每次取数时都需要重新设置日期--sellersku维度
def get_sale():
    sqlorder1 = f"""
    select DISTINCT
               b.id,
               d.other_shop_id  as account_id,
               a.order_id ,
               a.purchase_time as payment_time,
               a.currency,
               b.seller_sku,
              b.asinval as asin ,
              c.sku,
              IF(b.quantity = 0,b.quantity_old,b.quantity) as sale,
              c.quantity,
              b.total_price,
              b.total_price as sale_price
        from dcm_order a
        left join dcm_order_detail b   on a.order_id=b.order_id
        left join dcm_order_sku c on   b.id = c.order_detail_id
        left join yibai_dcm_base.dcm_shop_binding d on a.account_id = d.shop_id
        where a.platform_code = 'DMSAmazon'
        AND date(a.purchase_time) >= '2026-06-01'
        AND a.order_status !=40
        AND a.platform_status != 'Canceled'
        AND a.shop_id in (425)
        AND a.payment_status = 1
        AND a.is_abnormal = 0
        AND a.is_intercept = 0
        AND a.refund_status = 0
        AND a.total_price != 0
    """
    order = sqlorder(sqlorder1)

    # account_name泛欧处理
    site = account_group_fanou()
    order['account_id'].fillna(0, inplace=True)
    order['account_id'] = order['account_id'].astype(int)
    site = site[['account_id', 'account_name_eu']].drop_duplicates()
    order = order.merge(site, on='account_id', how='left')

    # 取汇率数据
    con = 'mysql+pymysql://yibai210249:AhDPCvo7j3@121.37.228.71:9030'
    # sql = f'''SELECT * FROM yibai_system.`yibai_currency_rate`'''
    # currency_rate = pd.read_sql(sql, con)

    sql = f'''SELECT * FROM yibai_system_kd_sync.`yibai_currency_rate`'''
    currency_rate = yibai_seasonal.ck_select_to_df(sql)

    today_date = datetime.datetime.today()
    today_month = today_date.month
    today_year = today_date.year
    if today_month < 10:
        rate_month = int(str(today_year) + "0" + str(today_month))
    else:
        rate_month = int(str(today_year) + str(today_month))

    currency_rate = currency_rate[(currency_rate["to_currency_code"] == 'USD') & (currency_rate["rate_month"] == rate_month)]
    currency_rate.drop_duplicates("from_currency_code", inplace=True)

    order1 = order.merge(currency_rate[["from_currency_code", "rate"]], how="left", left_on="currency",right_on="from_currency_code")
    order1["rate"] = order1["rate"].fillna(1)

    order1["rate"] = order1["rate"].astype(float)
    order1["sale_price"] = order1["sale_price"].astype(float)
    order1["total_price"] = order1["total_price"].astype(float)

    order1["销售额(美元)"] = order1["total_price"] * order1["rate"]
    order1["售价"] = order1["sale_price"] * order1["rate"]
    order1["销量"] = order1["sale"]

    # 获取最新采购价数据
    sqlprice = 'select sku_new_price.sku "erp_sku",sku_new_price.`最新采购价` from plant_week.sku_new_price'
    price = Plant(sqlprice)

    price['erp_sku'] = price['erp_sku'].astype(str)
    order1['sku'] = order1['sku'].astype(str)
    order1 = order1.merge(price, how='left', left_on='sku', right_on='erp_sku')
    order1["销库金额"] = order1["quantity"] * order1["最新采购价"].astype(float)

    # 计算account_name_eu, seller_sku, asin维度的销库金额、售价、销量及销售额
    order3 = order1.groupby(['account_name_eu', 'seller_sku', 'asin']).agg({"销库金额": 'sum'}).reset_index()
    order1 = order1.groupby(['account_name_eu', 'seller_sku', 'asin']).agg({"售价": 'first', "销量": 'sum', "销售额(美元)": 'sum'}).reset_index()

    # 匹配销库金额、售价及销售额
    order4 = order1.merge(order3, on=['account_name_eu', 'seller_sku', 'asin'], how='left')

    return order4

order = get_sale()
order

data6['站点_eu'].unique()

# 取出中文站点
order['站点_eu']=order['account_name_eu'].astype(str).apply(lambda x: chinesesplit(x))

# 计算站点+ASIN维度的销量、销售额以及销库金额
order = order.groupby(['站点_eu','asin']).agg({"销量":'sum',"销售额(美元)":'sum',"销库金额":'sum'}).reset_index()

# 匹配最近一个月的销量数据
data7 = data6.merge(order, left_on = ['站点_eu','ASIN'],right_on = ['站点_eu','asin'],how = 'left')

data7[data7['销量']>3]

# 取出最近一个月销量<3的数据
data7['销量'] = data7['销量'].fillna(0)
data7 = data7[data7['销量']<=3]

data7.columns
print(data7['add_delete'].value_counts())

# 已经被删除的链接不保留
data7 = data7[data7['add_delete'] == '']

# 对数据排序
data7.sort_values(by="货源状态是否正常", ascending=False, inplace=True)
data7.sort_values(by="产品状态是否正常", ascending=False, inplace=True)
data7.sort_values(by="sessions", ascending=False, inplace=True)
data7.sort_values(by="定价比", ascending=False, inplace=True)

data7.columns

data7.to_csv(r'C:\Users\Administrator\Desktop\0703\近30天销量也小于3的低销链接_yxh.csv', index=False)

# 连接季节性产品库数据：判断链接季节性强度
client = Client(
host="110.41.50.124",
port="15201",
user="yimai",
password="yimai_010",
database="yibai_seasonal_product_ym")
sql = f"""
             with
            season_info as (
                    SELECT info,
                        arrayElement(splitByChar(',', info),1) as account_name,
                        arrayElement(splitByChar(',', info),2) as seller_sku ,
                        arrayElement(splitByChar(',', info),3) as asin,
                        arrayElement(splitByChar(',', info),4) as erp_sku,
                        arrayJoin(JSONExtractKeys(sales_proportion_coef))  as "month",
                        JSONExtractString(sales_proportion_coef,"month") as "coef"
                    FROM yibai_seasonal_product_ym.season_product_predict_seller_sku
                    where info like '%%yxh'
            ),
            season_jicha as
            (
                select info, max(coef) max_coef, min(coef) min_coef, cast(max(coef) as float) - cast(min(coef) as float) `极差值`
                from season_info
                group by info
            )
            SELECT distinct account_name, seller_sku, asin, erp_sku, sj.max_coef, sj.min_coef, sj.`极差值`, si.month `峰值点月份`
            FROM season_info si
            inner join season_jicha sj
            on si.info = sj.info and si.coef = sj.max_coef;
        """
results = client.execute(sql)

columns = ['account_name','seller_sku','asin','erp_sku','max_coef','min_coef','极差值','峰值点月份']
data_season = pd.DataFrame(results, columns=columns)

# 极差值在0~0.7的 为 弱季节性
# 0.7~1.2的 为 中季节性
# 1.2+的为强季节性
data_season.loc[data_season['极差值']<0.7, '季节性强度'] = '弱季节性'
data_season.loc[(data_season['极差值']>=0.7) & (data_season['极差值']<=1.2), '季节性强度'] = '中季节性'
data_season.loc[data_season['极差值']>1.2, '季节性强度'] = '强季节性'

# 取出中文字符
def extract_chinese(s):
    account_id = s.split("$")[0]
    chinese_chars = re.findall(r'[\u4e00-\u9fa5]+', account_id)
    chinese_text = ''.join(chinese_chars)
    chinese_text = chinese_text.replace("站", "")

    return chinese_text

# 取出链接站点
data_season['account_name'].replace("中东", '阿联酋', regex=True, inplace=True)
data_season['site'] = data_season['account_name'].apply(extract_chinese)

data_season['site'].unique()

# 判断站点国家所在半球
data_season.loc[data_season['site'].isin(['英国', '墨西哥', '欧洲', '美国', '加拿大', '日本', '阿联酋', '新加坡', '沙特']),'半球'] = '北半球'
data_season.loc[data_season['site'].isin(['澳大利亚', '巴西']),'半球'] = '南半球'

# 判断季节性产品峰值点月份所在季节
def determine_season(df):
    # 确保DataFrame包含必要的列
    required_columns = ['季节性强度', '峰值点月份', '半球']
    if not all(col in df.columns for col in required_columns):
        raise ValueError("DataFrame 中缺少必要的列")

        # 初始化季节列
    df['季节'] = ''
    df['峰值点月份'] = df['峰值点月份'].astype(int)

    # 定义季节映射函数
    def map_season(row):
        if row['季节性强度'] != '弱季节性':
            if row['半球'] == '北半球':
                if 3 <= row['峰值点月份'] <= 5:
                    return '春季'
                elif 6 <= row['峰值点月份'] <= 8:
                    return '夏季'
                elif 9 <= row['峰值点月份'] <= 11:
                    return '秋季'
                else:  # 12, 1, 2
                    return '冬季'
            else:  # 南半球
                if 9 <= row['峰值点月份'] <= 11:
                    return '春季'
                elif 12 <= row['峰值点月份'] <= 2:
                    return '夏季'
                elif 3 <= row['峰值点月份'] <= 5:
                    return '秋季'
                else:  # 6, 7, 8
                    return '冬季'
        return ''

        # 使用apply方法应用映射函数

    df['季节'] = df.apply(map_season, axis=1)

    return df

# 调用函数
data_season = determine_season(data_season)

# 去除重复数据
data_season.drop_duplicates(['account_name', 'seller_sku', 'asin', 'erp_sku', 'max_coef'], inplace=True)

data_season['季节'].value_counts()

data_season = data_season[data_season['季节']!='']
data_season = data_season[['account_name', 'seller_sku', 'asin', 'erp_sku', 'site', '季节']]

data_season = data_season.rename(columns={'account_name' : 'account_name_eu', 'erp_sku' : 'sku'})

data7.columns

data7.shape

data8 = data7.merge(data_season,left_on=['account_name_eu', 'seller_sku', 'ASIN', 'sku'],right_on=['account_name_eu', 'seller_sku', 'asin', 'sku'], how='left')

data8.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了季节性的链接_yxh.csv', index=False)

# 去重：按照设定的规则，只保留重复数据的第一条
data8.sort_values(by="货源状态是否正常", ascending=False, inplace=True)
data8.sort_values(by="产品状态是否正常", ascending=False, inplace=True)
data8.sort_values(by="sessions", ascending=False, inplace=True)
data8.sort_values(by="定价比", ascending=False, inplace=True)
data1 = data8.groupby(['站点_eu', 'ASIN', '最大月销量新', '最大月销售额新', '最大月销库金额新']).agg({'add_delete':'first','sessions':'first','定价比':'first',
                                                                               '产品状态':'first', '货源状态':'first','销量':'first', '销售额(美元)':'first',
                                                                               '销库金额':'first','货源状态是否正常':'first',
                                                                               '产品状态是否正常':'first','定价比是否小于1.8':'first',
                                                                               '近30天流量是否大于0':'first', '季节':'first'}).reset_index()

data1[data1['sessions'].isna()]

data1.to_csv(r'C:\Users\Administrator\Desktop\0703\近30天销量也小于3的低销链接_new.csv', index=False)

# data1 = pd.read_csv('C:\\Users\\Administrator\\Desktop\\0722\\近30天销量也小于3的低销链接_new.csv')

#  匹配received_date
data_1 = data.groupby(['sku','fnsku','ASIN','account_name_eu', 'account_id', '站点', '站点_eu']).agg({'received_date' : 'min'}).reset_index()
data_2 = data_1.groupby(['站点_eu','ASIN']).agg({'received_date' : 'min'}).reset_index()

data8 = data1.merge(data_2, on=['站点_eu', 'ASIN'], how='left')

data8.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了首次到货时间的链接_yxh.csv', index=False)

# 取库存数据：需要每次更新最新的时间
stock_con = listing = Client(host='121.37.202.30', port='11644', user='209837', password='o03jRt3Pa_',database='yxh_mrp_result')

stk_sql = f"""SELECT biaoshi, `quantity`, `FBA可用库存`, `国际在途`, `erp_sku`
             FROM yxh_mrp_result.yxh_stock_{pd.Timestamp.now().strftime("%Y%m%d")} x"""

stockdata = read_ck(stock_con,stk_sql)

# 处理标识字段
stockdata["account_name_eu"] = stockdata["biaoshi"].apply(lambda x: x.split('$')[0])    # 取account_name
stockdata["account_name_eu"].replace("德国|法国|意大利|西班牙|荷兰|瑞典|波兰|土耳其|比利时|爱尔兰", '欧洲', regex=True, inplace=True)   # 泛欧处理
stockdata["account_name_eu"] = stockdata["account_name_eu"].replace("站", "", regex=True)  # 去掉多余字
stockdata['account_name_eu'] = stockdata["account_name_eu"].str.lower()  # account_num全部小写
stockdata["seller_sku"] = stockdata["biaoshi"].apply(lambda x: x.split("$")[1])  # 取seller_sku
stockdata["asin"] = stockdata["biaoshi"].apply(lambda x: x.split("$")[2].split("-")[1].split("@")[0])   # 取ASIN

stockdata["sku"] = stockdata["erp_sku"]

# 去除重复数据
stockdata = stockdata[['account_name_eu', 'seller_sku', 'asin', 'sku', 'quantity', 'FBA可用库存', '国际在途']].drop_duplicates(['account_name_eu', 'seller_sku', 'asin', 'sku'])
# 取出中文站点名
stockdata['站点_eu'] = stockdata['account_name_eu'].apply(lambda x: chinesesplit(x))

stockdata['站点_eu'].unique()

data8['站点_eu'].unique()

stockdata['站点_eu'] = stockdata['站点_eu'].replace("阿联酋|中东", '阿联酋', regex=True)
stockdata['站点_eu'].unique()

# 取最新采购价
sqlprice = 'select sku_new_price.sku,sku_new_price.`最新采购价` from plant_week.sku_new_price'
price  = Plant(sqlprice)

# 匹配最新采购价
stockdata = stockdata.merge(price, on = 'sku', how = 'left')

# stockdata['FBA库存'] = stockdata['FBA可用库存']*stockdata['quantity']
# stockdata['FBA在途'] = stockdata['国际在途']*stockdata['quantity']

# 计算库存金额、在途金额
stockdata['FBA库存金额'] = stockdata['FBA可用库存']*stockdata['最新采购价']
stockdata['FBA在途金额'] = stockdata['国际在途']*stockdata['最新采购价']

# 计算站点+ASIN维度的FBA可用库存、国际在途、FBA库存金额、FBA在途金额
stockdata1 = stockdata.groupby(['站点_eu','asin']).agg({'FBA可用库存':'sum','国际在途':'sum','FBA库存金额':'sum','FBA在途金额':'sum'}).reset_index()

# 匹配库存及金额
data9 = data8.merge(stockdata1,left_on = ['站点_eu','ASIN'],right_on = ['站点_eu','asin'],how = 'left')

del data9['asin']

data9.columns

data9.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了库存数据的低销链接_yxh.csv', index=False)

# 取新品表，每月更改日期--近半年转的FBA新品
sql = f"""
    SELECT account_id,seller_sku,asin,sku,logistics_attribute,create_date
    FROM yibai_sale_center_amztofba_yxh.yibai_amazon_listing_inventory_loader
    WHERE status in(3,4) AND create_date>='2026-01-01'
"""
con = 'mysql+pymysql://yibai209837:vctgxHWZMg@121.37.228.71:9030'
# newdata=pd.read_sql(sql,con)
newdata=liuliang_new1(sql)
site = account_group_fanou()
site = site[['account_id','站点_eu']].drop_duplicates()

# 匹配泛欧后的站点
newdata = newdata.merge(site, on = 'account_id', how = 'left')

# 按照创建时间排序
newdata.sort_values(by='create_date',inplace = True)

# 添加判断是否新品的标识符
newdata['是否是近半年新品'] = '是'

# 去除重复数据
newdata = newdata[['站点_eu','asin','是否是近半年新品']].drop_duplicates()

# 匹配新品表，判断是否为新品
data10 = data9.merge(newdata,left_on = ['站点_eu','ASIN'],right_on = ['站点_eu','asin'],how = 'left')

del data10['asin']

data10.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了新品数据的低销链接.csv', index=False)# 不匹配新品了

data10 = data9.copy()

# 取订单表数据：站点+ASIN维度
def get_sale(today):
    sqlorder1 = f"""
     select DISTINCT
               b.id,
               d.other_shop_id  as account_id,
               a.order_id ,
               a.purchase_time as payment_time,
               a.currency,
               b.seller_sku,
              b.asinval as asin ,
              c.sku,
              IF(b.quantity = 0,b.quantity_old,b.quantity) as sale,
              c.quantity,
              b.total_price
        from dcm_order a
        left join dcm_order_detail b   on a.order_id=b.order_id
        left join dcm_order_sku c on   b.id = c.order_detail_id
        left join yibai_dcm_base.dcm_shop_binding d on a.account_id = d.shop_id
        where a.platform_code = 'DMSAmazon'
        AND date(a.purchase_time) > '{today}'
        AND date(a.purchase_time)<= DATE_ADD('{today}',interval 1 month)
        AND a.order_status !=40
        AND a.platform_status != 'Canceled'
        AND a.shop_id in (425)
        AND a.payment_status = 1
        AND a.is_abnormal = 0
        AND a.is_intercept = 0
        AND a.refund_status = 0
        AND a.total_price != 0
    """
    order = sqlorder(sqlorder1)

    site = account_group_fanou()
    order['account_id'].fillna(0, inplace=True)
    order['account_id'] = order['account_id'].astype(int)
    site = site[['account_id', '站点_eu']].drop_duplicates()
    order = order.merge(site, on='account_id', how='left')

    order["销量"] = order["sale"]
    order = order.groupby(['站点_eu', 'asin']).agg({"销量": 'sum'}).reset_index()

    return order

# 取近6个月订单表中price>0数据
start_date = pd.to_datetime("2026-01-01")
end_date = pd.to_datetime("2026-07-01")
date_range = pd.date_range(start_date, end_date, freq='M')

# 搭建最终所需数据的模版
data11 = data10[['站点_eu','ASIN']].copy()
data11.loc[:,"近半年销量"]=0
# data11.loc[:,"近半年销售额(美元)"]=0
# data11.loc[:,"近半年销库金额(万元)"]=0

# 初始化一个空的 DataFrame 来存储每月的销量数据
monthly_sales = pd.DataFrame()

# 遍历日期范围，获取每月的销量数据
for date in date_range:
    today = date.strftime("%Y-%m-%d")
    result = get_sale(today)
    monthly_sales = pd.concat([monthly_sales, result], ignore_index=True)
    print(today)

monthly_sales1 = monthly_sales.copy()
monthly_sales_gross = monthly_sales1.groupby(['站点_eu', 'asin']).agg({'销量':'sum'}).reset_index()

# 合并数据
data11 = data11.merge(monthly_sales_gross, left_on=['站点_eu', 'ASIN'], right_on=['站点_eu', 'asin'], how='left').fillna(0)
data11['近半年销量'] = data11['销量']

data11.drop(['asin', '销量'], axis=1, inplace=True)

# 匹配近半年销量
data10 = data10.merge(data11, on=['站点_eu', 'ASIN'], how='left')

sdata = data[['站点_eu','ASIN','seller_sku']].drop_duplicates()

# 计算站点+sellersku维度的销量：近半年
def get_sale_sellersku(today):
    sqlorder1 = f"""
    select DISTINCT
               b.id,
               d.other_shop_id  as account_id,
               a.order_id ,
               a.purchase_time as payment_time,
               a.currency,
               b.seller_sku,
              b.asinval as asin ,
              c.sku,
              IF(b.quantity = 0,b.quantity_old,b.quantity) as sale,
              c.quantity,
              b.total_price
        from dcm_order a
        left join dcm_order_detail b   on a.order_id=b.order_id
        left join dcm_order_sku c on   b.id = c.order_detail_id
        left join yibai_dcm_base.dcm_shop_binding d on a.account_id = d.shop_id
        where a.platform_code = 'DMSAmazon'
        AND date(a.purchase_time) > '{today}'
        AND date(a.purchase_time)<= DATE_ADD('{today}',interval 1 month)
        AND a.order_status !=40
        AND a.platform_status != 'Canceled'
        AND a.shop_id in (425)
        AND a.payment_status = 1
        AND a.is_abnormal = 0
        AND a.is_intercept = 0
        AND a.refund_status = 0
        AND a.total_price != 0
    """
    order = sqlorder(sqlorder1)

    # 匹配泛欧后的站点
    site = account_group_fanou()
    order['account_id'] = order['account_id'].fillna(0)
    order['account_id'] = order['account_id'].astype(int)
    site = site[['account_id', '站点_eu']].drop_duplicates()
    order = order.merge(site, on='account_id', how='left')

    order["销量"] = order["sale"]
    order = order.groupby(['站点_eu', 'seller_sku']).agg({"销量": 'sum'}).reset_index()

    return order

# 取近6个月订单表中price>0数据
start_date = pd.to_datetime("2026-01-01")
end_date = pd.to_datetime("2026-07-01")
date_range = pd.date_range(start_date, end_date, freq='M')

# 匹配站点+ASIN维度计算出的最大月销量、最大月销售额以及最大月销库金额
# data11--含近半年销量-站点_eu&asin维度
data12 = data11.merge(sdata,on = ['站点_eu','ASIN'], how = 'left')
data12.loc[:,"近半年销量_sellersku"]=0

# 初始化一个空的 DataFrame 来存储每月的销量数据
monthly_sales = pd.DataFrame()

# 遍历日期范围，获取每月的销量数据
for date in date_range:
    today = date.strftime("%Y-%m-%d")
    result = get_sale_sellersku(today)
    monthly_sales = pd.concat([monthly_sales, result], ignore_index=True)
    print(today)

monthly_sales_gross = monthly_sales.groupby(['站点_eu', 'seller_sku']).agg({'销量':'sum'}).reset_index()

# 合并数据
data12 = data12.merge(monthly_sales_gross, on=['站点_eu', 'seller_sku'], how='left').fillna(0)
data12['近半年销量_sellersku'] = data12['销量']

data12.drop(['销量'], axis=1, inplace=True)

# 计算站点+ASIN的 sellersku维度的 近半年销量
data13 = data12.groupby(["站点_eu","ASIN"]).agg({"近半年销量_sellersku": 'sum'}).reset_index()

# 匹配近半年销量——sellersku维度
data10 = data10.merge(data13, on=['站点_eu', 'ASIN'], how='left')

data10.loc[:,'近半年销量新']=data10['近半年销量']
data10.loc[data10['近半年销量']<=data10['近半年销量_sellersku'],'近半年销量新']=data10['近半年销量_sellersku']

data10.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了近半年销量的低销链接_yxh.csv', index=False)

# data10 = pd.read_csv(r'C:\Users\Administrator\Desktop\0722\匹配了近半年销量的低销链接_yxh.csv')

data10['sessions'].isna().sum()

data10[data10['近半年销量新'] > 5]

print(data10.columns)

# 更新最大月销量数据，与最近30天销量数据做比，若最近30天的数据大于过去12个月每个月的最大月销量，则取两者中最大值，确保不多删除链接
data10['最大月销量'] = data10['最大月销量新']
data10.loc[data10['最大月销量新'] < data10['销量'],'最大月销量'] = data10['销量']
data10['最大月销售额(万美元)'] = data10['最大月销售额新'] / 10000
data10.loc[data10['最大月销量新'] < data10['销量'],'最大月销售额(万美元)'] = data10['销售额(美元)'] / 10000
data10['最大月销库金额(万元)'] = data10['最大月销库金额新'] / 10000
data10.loc[data10['最大月销量新'] < data10['销量'],'最大月销库金额(万元)'] = data10['销库金额'] / 10000

data10['FBA库存金额(万元)'] = data10['FBA库存金额']/10000
data10['FBA在途金额(万元)'] = data10['FBA在途金额']/10000

data10['定价比'] = data10['定价比'].astype(float)
data10.loc[data10['定价比']<=1.8,'定价比是否小于1.8'] = '是'
data10.loc[data10['定价比']>1.8,'定价比是否小于1.8'] = '否'
data10.loc[data10['定价比'].isna(),'定价比是否小于1.8'] = '未知'
data10.loc[data10['sessions'].isna(),'近30天流量是否大于0'] = '未知'

reference_date = pd.to_datetime('2026-07-01')
data10['received_date'] = pd.to_datetime(data10['received_date'])

data10['首次签收到货距今天数'] = (reference_date - data10['received_date']).dt.days

data10[data10['首次签收到货距今天数']<=360]

data_taotai = data10[data10['近半年销量新'] <= 5]
print(data_taotai.shape)
print(data_taotai[data_taotai['首次签收到货距今天数']<=360].shape)

part1 = data_taotai[(data_taotai['首次签收到货距今天数']>360) & (data_taotai['最大月销量'] <= 3)]
part2 = data_taotai[(data_taotai['首次签收到货距今天数']<=360) & (data_taotai['最大月销量']<=2) & ((data_taotai['季节'].isna()) | (data_taotai['季节'] == '春季'))]
print(part1.shape, part2.shape)

part1['是否淘汰'] = '是'
part1['淘汰类型'] = 'part1'

# 判断链接是否淘汰
part2['是否淘汰']  = '否'
part2.loc[part2['货源状态是否正常']=='否','是否淘汰'] = '是'
part2.loc[part2['产品状态是否正常']=='否','是否淘汰'] = '是'
part2.loc[part2['近30天流量是否大于0']=='否','是否淘汰'] = '是'
part2.loc[part2['定价比是否小于1.8']=='否','是否淘汰'] = '是'
# part2.loc[part2['是否是近半年新品']=='是','是否淘汰'] = '否'
part2['淘汰类型'] = 'part2'

part2['是否淘汰'].value_counts()

part2[part2['是否淘汰']=='否']['sessions'].isna().sum()

part2[part2['是否淘汰']=='是']['sessions'].isna().sum()

data10_1 = pd.concat([part1, part2], ignore_index=True)

data10_1.to_csv(r'C:\Users\Administrator\Desktop\0703\匹配了是否淘汰标签的低销链接_yxh.csv', index=False)

data11 = data10_1[data10_1['是否淘汰']=='是']

data11['淘汰类型'].value_counts()

data11.to_csv(r'C:\Users\Administrator\Desktop\0703\7月低销淘汰链接_新_yxh.csv', index=False)

# data11 = pd.read_csv(r'C:\Users\Administrator\Desktop\0819\8月低销淘汰链接_新_yxh.csv')

data11['remark'] = '4月淘汰'

data_last_month = pd.read_csv(r'C:\Users\Administrator\Desktop\0703\04月低销淘汰链接_新_yxh.csv')
# del data_last_month['Unnamed: 0']

data_last_month['remark'] = '4月淘汰'
data_last_month = data_last_month[['站点_eu', 'ASIN', 'remark']]

# 匹配上月数据
datanew = data11.merge(data_last_month,on = ['站点_eu', 'ASIN'],how = 'outer')

# 取出新增淘汰数据
datanew['是否为新增淘汰'] = '否'
datanew.loc[(datanew['remark_x'] == '7月淘汰') & (datanew['remark_y'] != '4月淘汰'), '是否为新增淘汰'] = '新增淘汰'
datanew.loc[(datanew['remark_x'] != '7月淘汰') & (datanew['remark_y'] == '4月淘汰'), '是否为新增淘汰'] = '退出淘汰'
datanew.loc[(datanew['remark_x'] == '7月淘汰') & (datanew['remark_y'] == '4月淘汰'), '是否为新增淘汰'] = '持续淘汰'

datanew['是否为新增淘汰'].value_counts()

datanew.to_csv(r'C:\Users\Administrator\Desktop\0703\7月低销淘汰链接(含是否新增淘汰标签).csv', index=False)

# datanew = pd.read_csv(r'C:\Users\Administrator\Desktop\0722\6月新增低销淘汰链接.csv')

data11 = pd.read_csv(r'C:\Users\Administrator\Desktop\0703\07月低销淘汰链接_新_yxh.csv')
erp_sku = pd.read_csv(r'C:\Users\Administrator\Desktop\0703\匹配了sku数据的链接_yxh.csv')
erp_sku.rename(columns={'sku':'系统sku'},inplace=True)
erp_sku.columns

data = pd.read_csv(r'C:\Users\Administrator\Desktop\0703\data.csv')

account_group = account_group_fanou()
account_group = account_group[['account_id', 'group_name', 'part']]

data['account_id'] = data['account_id'].astype(int)
data = data.merge(account_group, on=['account_id'], how='left')
del data['received_date']

account_group = account_group_fanou()
account_group = account_group[['account_id', 'group_name', 'part','account_name_eu']]
account_group.to_csv(r'C:\Users\Administrator\Desktop\0703\小组信息-7月.csv')

data12 = data11.merge(data, on=['站点_eu', 'ASIN'], how='left')
data12 = data12.merge(erp_sku[[ 'ASIN','seller_sku','account_name_eu','系统sku']].drop_duplicates(), on=[ 'ASIN','seller_sku','account_name_eu'], how='left')

data12.columns

data12 = data12[['站点_eu', 'ASIN', 'sku', 'fnsku', 'seller_sku','系统sku', 'account_id',
       'group_name', 'part', 'add_delete', 'received_date',
       'sessions', '定价比', '产品状态', '货源状态', '货源状态是否正常',
       '产品状态是否正常', '定价比是否小于1.8', '近30天流量是否大于0', '季节', '首次签收到货距今天数',
       'FBA可用库存', '国际在途', '近半年销量新', '最大月销量', '最大月销售额(万美元)', '最大月销库金额(万元)',
       'FBA库存金额(万元)', 'FBA在途金额(万元)', '是否淘汰', '淘汰类型']]

data12 = data12.rename(columns={
                                'received_date':'首次签收到货时间(站点+asin维度)',
                                '首次签收到货距今天数' : '首次签收到货距今天数(站点+asin维度)',
                                '近30天流量是否大于0':'近60天流量是否大于0(站点+asin维度)',
                                'FBA可用库存':'FBA可用库存(站点+asin维度)',
                                '国际在途' :'国际在途(站点+asin维度)',
                                '近半年销量新' : '近半年销量(站点+asin维度)',
                                '最大月销量':'最大月销量(站点+asin维度)',
                                '最大月销售额(万美元)':'最大月销售额(万美元)(站点+asin维度)',
                                '最大月销库金额(万元)':'最大月销库金额(万元)(站点+asin维度)',
                                'FBA库存金额(万元)':'FBA库存金额(万元)(站点+asin维度)',
                                'FBA在途金额(万元)':'FBA在途金额(万元)(站点+asin维度)',
                                })
data12.columns

data12 = data12.drop_duplicates(subset=['站点_eu', 'ASIN', 'sku', 'fnsku', 'seller_sku','系统sku'])
data12['淘汰状态'] = ''
data12.loc[(datanew["sessions"] >= 20) & (data12["定价比"] < 1), '淘汰状态'] = '退出淘汰'
data12.loc[(datanew["sessions"] >= 100) & (data12["定价比"] >= 1) & (data12["定价比"] < 1.3), '淘汰状态'] = '退出淘汰'
data12.loc[(datanew["sessions"] >= 200) & (data12["定价比"] >= 1.3) & (data12["定价比"] < 1.5), '淘汰状态'] = '退出淘汰'

data12.loc[(datanew["sessions"] < 200) & (data12["定价比"] >= 1.8), '淘汰状态'] = '永久淘汰'
data12.loc[(datanew["sessions"] < 20) & (data12["定价比"] >= 1.5) & (data12["定价比"] < 1.8), '淘汰状态'] = '永久淘汰'
data12.loc[(datanew["sessions"] < 10) & (data12["定价比"] >= 1.3) & (data12["定价比"] < 1.5), '淘汰状态'] = '永久淘汰'

data12.to_excel(r'C:\Users\Administrator\Desktop\0703\7月低销淘汰数据明细-含系统sku.xlsx',index=False)