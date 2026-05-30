import os
import json
import sys
import mysql.connector
import re
import logging
import traceback
import threading
from datetime import datetime
from dotenv import load_dotenv
from urllib.parse import urlparse
from mysql.connector import Error
import uuid

load_dotenv()
BUILDER_ID = int(os.getenv('BUILDER_ID', 10))

# 配置错误日志
error_logger = logging.getLogger('import_error')
error_logger.setLevel(logging.ERROR)

# 创建文件处理器
error_handler = logging.FileHandler('error.log', encoding='utf-8')
error_handler.setLevel(logging.ERROR)

# 创建格式化器
error_formatter = logging.Formatter(
    '%(asctime)s - %(levelname)s - %(message)s\n'
    '%(error_details)s\n'
    '%(separator)s\n',
    datefmt='%Y-%m-%d %H:%M:%S'
)
error_handler.setFormatter(error_formatter)

# 添加处理器到日志器
error_logger.addHandler(error_handler)

def log_error(error_type, data, exception, extra_info=None):
    """
    记录详细的错误日志
    
    Args:
        error_type: 错误类型 ('community', 'floorplan', 'property')
        data: 导致错误的数据
        exception: 异常对象
        extra_info: 额外信息字典
    """
    error_details = []
    error_details.append(f"错误类型: {error_type}")
    error_details.append(f"异常信息: {str(exception)}")
    error_details.append(f"异常类型: {type(exception).__name__}")
    
    # 添加堆栈跟踪
    error_details.append("\n堆栈跟踪:")
    error_details.append(traceback.format_exc())
    
    # 添加数据信息
    error_details.append("\n相关数据:")
    if error_type == 'community':
        error_details.append(f"  社区名称: {data.get('name', 'N/A')}")
        error_details.append(f"  地址: {data.get('address', 'N/A')}")
        error_details.append(f"  URL: {data.get('url', 'N/A')}")
    elif error_type == 'floorplan':
        error_details.append(f"  户型名称: {data.get('name', 'N/A')}")
        error_details.append(f"  价格: {data.get('price', 'N/A')}")
        error_details.append(f"  面积: {data.get('sqft', 'N/A')}")
    elif error_type == 'property':
        error_details.append(f"  房源地址: {data.get('address', 'N/A')}")
        error_details.append(f"  房源名称: {data.get('name', 'N/A')}")
        error_details.append(f"  状态: {data.get('status', 'N/A')}")
        error_details.append(f"  价格: {data.get('price', 'N/A')}")
    
    # 添加额外信息
    if extra_info:
        error_details.append("\n额外信息:")
        for key, value in extra_info.items():
            error_details.append(f"  {key}: {value}")
    
    # 添加完整数据（JSON格式）
    error_details.append("\n完整数据:")
    try:
        error_details.append(json.dumps(data, indent=2, ensure_ascii=False))
    except:
        error_details.append(str(data))
    
    # 记录日志
    error_logger.error(
        f"{error_type.upper()} 入库失败",
        extra={
            'error_details': '\n'.join(error_details),
            'separator': '=' * 100
        }
    )
    
    # 同时打印到控制台
    print(f"\n{'='*80}")
    print(f"错误已记录到 error.log")
    print(f"错误类型: {error_type}")
    print(f"异常: {str(exception)}")
    print(f"{'='*80}\n")

class DBConnector:
    # 类级别的连接池，所有实例共享
    _main_pool = None
    _log_pool = None
    _pool_lock = threading.Lock()
    
    @classmethod
    def get_main_pool(cls):
        """获取主数据库连接池"""
        with cls._pool_lock:
            if cls._main_pool is None:
                dbconfig = {
                    "host": os.getenv('DB_HOST'),
                    "user": os.getenv('DB_USER'),
                    "password": os.getenv('DB_PASSWORD'),
                    "database": os.getenv('DB_NAME'),
                    "port": int(os.getenv('DB_PORT', 3306))
                }
                cls._main_pool = mysql.connector.pooling.MySQLConnectionPool(
                    pool_name="main_db_pool",
                    pool_size=10,
                    **dbconfig
                )
        return cls._main_pool
    
    @classmethod
    def get_log_pool(cls):
        """获取日志数据库连接池"""
        with cls._pool_lock:
            if cls._log_pool is None:
                dbconfig = {
                    "host": os.getenv('DB_LOG_HOST'),
                    "user": os.getenv('DB_LOG_USER'),
                    "password": os.getenv('DB_LOG_PASSWORD'),
                    "database": os.getenv('DB_LOG_NAME'),
                    "port": int(os.getenv('DB_LOG_PORT', 3306))
                }
                cls._log_pool = mysql.connector.pooling.MySQLConnectionPool(
                    pool_name="log_db_pool",
                    pool_size=10,
                    **dbconfig
                )
        return cls._log_pool
    
    def __init__(self):
        # 使用类级别的连接池，避免重复创建连接
        pool = self.get_main_pool()
        self.connection = pool.get_connection()
    
    def execute_query(self, query, params=None, return_id=False, fetch_results=True):
        cursor = self.connection.cursor(buffered=True)  # 明确指定缓冲
        try:
            cursor.execute(query, params or ())
            if return_id:
                self.connection.commit()
                result = cursor.lastrowid
            elif fetch_results:
                result = cursor.fetchall()
                self.connection.commit()
            else:
                self.connection.commit()
                result = cursor.rowcount  # 返回受影响的行数
            cursor.close()  # 显式关闭游标
            return result
        except Error as e:
            print(f"Database error: {e}")
            cursor.close()  # 确保异常时也关闭游标
            return None
    
    def close(self):
        """关闭数据库连接"""
        try:
            if self.connection and self.connection.is_connected():
                self.connection.close()
                print("数据库连接已关闭")
        except Exception as e:
            print(f"关闭数据库连接时出错: {e}")

class CommunityImporter:
    @staticmethod
    def normalize_property_status(raw_status):
        """
        归一化房源状态
        
        Args:
            raw_status (str): 原始状态字符串
            
        Returns:
            str: 归一化后的状态 ('For Sale', 'Coming Soon', 'Sold')
        """
        if not raw_status:
            return 'Sold'
        
        status_lower = raw_status.strip().lower()
        
        # For Sale: 立即可入住的状态
        if ('move in now' in status_lower or
            'move-in now' in status_lower or
            'available' in status_lower or
            'for sale' in status_lower or
            'released for sale' in status_lower or
            'released' in status_lower or
            'quick move' in status_lower or 
            'quick-move' in status_lower or 
            'qmi' in status_lower or
            'move in ready' in status_lower or
            'move-in ready' in status_lower or
            'former model home' in status_lower or
            'home of the month' in status_lower):
            return 'For Sale'
        
        # Coming Soon: 未来可入住的状态，包含具体月份/年份
        if ('coming soon' in status_lower or
            'coming' in status_lower or 
            'under_construction' in status_lower or 
            'under construction' in status_lower or
            'est. completion' in status_lower or
            'move-in' in status_lower or  # 包含具体时间的move-in
            re.search(r'(january|february|march|april|may|june|july|august|september|october|november|december)', status_lower) or
            re.search(r'(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)', status_lower) or
            re.search(r'202[4-9]', status_lower)):  # 2024-2029年份
            return 'Coming Soon'
        
        # 其他有值的情况默认为 Sold
        if raw_status.strip():
            return 'Sold'
        
        return 'Sold'
    
    @staticmethod
    def parse_garage(val):
        """将 garage 字段安全转换为 int，提取最大数字，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, int):
            return val
        if isinstance(val, float):
            return int(val)
        if isinstance(val, str):
            v = val.strip().lower()
            # 提取所有数字
            nums = re.findall(r'\d+', v)
            if not nums:
                return None
            # 取最大值
            return int(max(nums, key=int))
        return None
    @staticmethod
    def parse_stories(val):
        """将 stories 字段安全转换为 int，区间取最小值，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, int):
            return val
        if isinstance(val, float):
            return int(val)
        if isinstance(val, str):
            v = val.strip().lower()
            # 处理区间 "1-2" "1–2" 只取最小值
            if '–' in v or '-' in v:
                sep = '–' if '–' in v else '-'
                v = v.split(sep)[0].strip()
            v = re.sub(r'[^\d]', '', v)
            if not v:
                return None
            try:
                return int(v)
            except Exception:
                return None
        return None

    @staticmethod
    def parse_tax_rate(val):
        """将 tax_rate 字段安全转换为 float，去除%等符号，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            v = val.strip().replace('%', '').replace(' ', '')
            if v.lower() in ('', '-', 'n/a', 'null', 'none'):
                return None
            v = re.sub(r'[^\d\.]', '', v)
            if not v:
                return None
            try:
                return float(v)
            except Exception:
                return None
        return None
    @staticmethod
    def parse_home_insurance(val):
        """将 home_insurance 字段安全转换为 float，去除单位和符号，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            v = val.strip().replace('$', '').replace(',', '').replace('/年', '').replace('/yr', '').replace('每年', '').replace('%', '').replace(' ', '')
            if v.lower() in ('', '-', 'n/a', 'null', 'none'):
                return None
            v = re.sub(r'[^\d\.]', '', v)
            if not v:
                return None
            try:
                return float(v)
            except Exception:
                return None
        return None

    @staticmethod
    def parse_hoa(val):
        """将 hoa 字段安全转换为 float，去除单位和符号，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            v = val.strip().replace('$', '').replace(',', '').replace('/年', '').replace('/yr', '').replace('每年', '').replace('%', '').replace(' ', '')
            if v.lower() in ('', '-', 'n/a', 'null', 'none'):
                return None
            v = re.sub(r'[^\d\.]', '', v)
            if not v:
                return None
            try:
                return float(v)
            except Exception:
                return None
        return None
    @staticmethod
    def parse_property_tax(val):
        """将 property_tax 字段安全转换为 float，去除单位和符号，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            v = val.strip().replace('$', '').replace(',', '').replace('/年', '').replace('/yr', '').replace('每年', '').replace('%', '').replace(' ', '')
            if v.lower() in ('', '-', 'n/a', 'null', 'none'):
                return None
            v = re.sub(r'[^\d\.]', '', v)
            if not v:
                return None
            try:
                return float(v)
            except Exception:
                return None
        return None
    @staticmethod
    def parse_bedrooms(val):
        """将 bedrooms 字段安全转换为 int/float，去除单位如 bd，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return val
        if isinstance(val, str):
            v = val.strip().lower().replace('bd', '').replace('bed', '').replace('beds', '').replace('卧室', '')
            # 处理区间 "3–4" 或 "3-4"，只取最小值
            if '–' in v or '-' in v:
                sep = '–' if '–' in v else '-'
                v = v.split(sep)[0].strip()
            v = re.sub(r'[^\d\.]', '', v)  # 只保留数字和小数点
            if v in ('', '-', 'N/A', 'n/a', 'null', 'None'):
                return None
            try:
                if '.' in v:
                    return float(v)
                return int(v)
            except Exception:
                return None
        return None

    @staticmethod
    def parse_bathrooms(val):
        """将 bathrooms 字段安全转换为 float，去除单位如 ba，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            v = val.strip().lower().replace('ba', '').replace('bath', '').replace('baths', '').replace('卫', '')
            # 处理区间 "2–3" 或 "2-3"，只取最小值
            if '–' in v or '-' in v:
                sep = '–' if '–' in v else '-'
                v = v.split(sep)[0].strip()
            v = re.sub(r'[^\d\.]', '', v)
            if v in ('', '-', 'N/A', 'n/a', 'null', 'None'):
                return None
            try:
                return float(v)
            except Exception:
                return None
        return None

    @staticmethod
    def parse_size(val):
        """将 sqft 字段安全转换为 float，去除单位如 ft²、㎡，非法或空值返回 None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            v = val.lower().replace('ft²', '').replace('ft', '').replace('㎡', '').replace('m²', '').replace(',', '').replace('平方英尺', '').replace('平米', '').strip()
            v = v.split(' ')[0] if ' ' in v else v
            v = re.sub(r'[^\d\.]', '', v)
            if v in ('', '-', 'N/A', 'n/a', 'null', 'None'):
                return None
            try:
                return float(v)
            except Exception:
                return None
        return None

    @staticmethod
    def safe_price(val):
        """将价格字段安全转换为float，非法或空值返回None"""
        if val is None:
            return None
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            v = val.replace('$', '').replace(',', '').strip()
            if v in ('', '-', 'N/A', 'n/a', 'null', 'None'):
                return None
            try:
                return float(v)
            except Exception:
                return None
        return None
    @staticmethod
    def safe_float(val, lonlat=None):
        try:
            if val is None or val == '' or (isinstance(val, str) and not val.strip()):
                return None
            f = round(float(val), 6)
            if lonlat == 'lat' and not (-90 <= f <= 90):
                return None
            if lonlat == 'lon' and not (-180 <= f <= 180):
                return None
            return f
        except Exception:
            return None

    @staticmethod
    def parse_price_range(price_range_str):
        """
        解析价格范围字符串，支持K、M等单位
        
        Args:
            price_range_str (str): 价格范围字符串，如 "$361K-$422K", "From $300K", "$1.2M-$1.5M"
            
        Returns:
            tuple: (price_from_val, price_max) 两个整数值
        """
        if not price_range_str:
            return None, None
        
        try:
            # 提取所有价格，支持K、M单位
            # 匹配模式：$数字[.数字]K/M 或 $数字[,数字]
            price_pattern = r'\$(\d+(?:[,\.]\d+)*)[KMkm]?'
            matches = re.findall(price_pattern, str(price_range_str))
            
            if not matches:
                return None, None
            
            prices = []
            for match in matches:
                # 清理数字字符串
                clean_number = match.replace(',', '')
                
                # 检查原始字符串中对应位置是否有K或M
                price_str = f"${match}"
                start_pos = price_range_str.find(price_str)
                if start_pos != -1:
                    end_pos = start_pos + len(price_str)
                    if end_pos < len(price_range_str):
                        unit = price_range_str[end_pos].upper()
                        if unit == 'K':
                            # K表示千，乘以1000
                            if '.' in clean_number:
                                prices.append(int(float(clean_number) * 1000))
                            else:
                                prices.append(int(clean_number) * 1000)
                        elif unit == 'M':
                            # M表示百万，乘以1000000
                            if '.' in clean_number:
                                prices.append(int(float(clean_number) * 1000000))
                            else:
                                prices.append(int(clean_number) * 1000000)
                        else:
                            # 没有单位，直接使用数字
                            prices.append(int(float(clean_number)))
                    else:
                        # 字符串结尾，没有单位
                        prices.append(int(float(clean_number)))
                else:
                    # 没找到匹配位置，直接使用数字
                    prices.append(int(float(clean_number)))
            
            # 返回价格范围
            if len(prices) >= 2:
                return min(prices), max(prices)
            elif len(prices) == 1:
                return prices[0], None
            else:
                return None, None
                
        except Exception as e:
            print(f"价格解析错误: {price_range_str} - {str(e)}")
            return None, None
            
    def __init__(self):
        self.db = DBConnector()
    
    def close(self):
        """关闭数据库连接"""
        if hasattr(self, 'db') and self.db:
            self.db.close()
    
    def get_related_floorplan_id(self, property_data, community_id):
        """通过房源数据获取关联的户型ID，支持模糊匹配"""
        # 通过户型名称匹配
        plan_names = [property_data.get('plan'), property_data.get('plan_name'), property_data.get('floorplan')]
        plan_names = [p for p in plan_names if p]
        for floorplan_name in plan_names:
            # 精确匹配
            check_query = """SELECT id FROM floorplan WHERE name = %s AND community_id = %s"""
            result = self.db.execute_query(check_query, (floorplan_name, community_id))
            if result:
                return result[0][0]
            # 忽略大小写和空格的模糊匹配
            check_query2 = """SELECT id, name FROM floorplan WHERE community_id = %s"""
            all_plans = self.db.execute_query(check_query2, (community_id,))
            for pid, fname in all_plans or []:
                if fname and floorplan_name and fname.strip().lower() == floorplan_name.strip().lower():
                    return pid
                # 更宽松的包含关系
                if fname and floorplan_name and (floorplan_name.strip().lower() in fname.strip().lower() or fname.strip().lower() in floorplan_name.strip().lower()):
                    return pid
        return None


    def process_community(self, data):
        # 处理社区数据
        # 统一格式化各字段
        name = (data.get('name', '') or '').strip().lower()
        address = (data.get('address', '') or '').strip().lower()
        url = (data.get('url', '') or '').strip()
        
        # 从 location 对象中获取 zip_code
        location = data.get('location', {})
        zip_code = (location.get('zip', '') or '').strip()
        
        # 三层判断社区是否已存在（都加上 builder 条件防止跨 builder 冲突）：
        # 1. 优先用 URL + builder 判断（最准确）
        existing = None
        if url:
            check_query = """SELECT uuid FROM community WHERE website = %s AND builder = %s"""
            existing = self.db.execute_query(check_query, (url, BUILDER_ID))
            if existing:
                print(f"通过URL+builder找到已存在社区: {url}")
        
        # 2. 如果URL没找到，用 name + zip + builder 判断
        if not existing and name and zip_code:
            check_query = """SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND zip = %s AND builder = %s"""
            existing = self.db.execute_query(check_query, (name, zip_code, BUILDER_ID))
            if existing:
                print(f"通过name+zip+builder找到已存在社区: {name} + {zip_code}")
        
        # 3. 如果还没找到，用 name + address + builder 判断
        if not existing and name and address:
            check_query = """SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND LOWER(TRIM(address)) = %s AND builder = %s"""
            existing = self.db.execute_query(check_query, (name, address, BUILDER_ID))
            if existing:
                print(f"通过name+address+builder找到已存在社区: {name} + {address}")
        
        if not existing:
            print(f"新社区将被创建: {name}")
        
        amenities_json = json.dumps(data['amenities'], ensure_ascii=False) if 'amenities' in data and isinstance(data['amenities'], list) else '[]'
        nearby_json = json.dumps(data['nearbyplaces'], ensure_ascii=False) if 'nearbyplaces' in data and isinstance(data['nearbyplaces'], list) else '[]'
        access_json = json.dumps(data['access'], ensure_ascii=False) if 'access' in data and isinstance(data['access'], list) else '[]'
        dining_json = json.dumps(data['dining'], ensure_ascii=False) if 'dining' in data and isinstance(data['dining'], list) else '[]'
        # 解析 details.sqft_range、bed_range、bath_range、car_garage
        size_min, size_max = None, None
        bedrooms, bedrooms_max = None, None
        bath_min, bath_max = None, None
        stories, stories_max = None, None  # 添加stories字段处理
        price_from_val, price_max = None, None  # 添加price_from处理
        details = data.get('details', {})
        sqft_range = details.get('sqft_range') if isinstance(details, dict) else None
        bed_range = details.get('bed_range') if isinstance(details, dict) else None
        bath_range = details.get('bath_range') if isinstance(details, dict) else None
        car_garage = details.get('car_garage') if isinstance(details, dict) else None
        stories_range = details.get('stories_range') if isinstance(details, dict) else None  # 添加stories_range处理
        price_range = details.get('price_range') if isinstance(details, dict) else None
        
        # 处理price_from价格范围
        if price_range:
            price_from_val, price_max = self.parse_price_range(price_range)
        else:
            price_from_val = price_max = None
        
        # 处理stories_range
        if stories_range:
            if isinstance(stories_range, str) and ('–' in stories_range or '-' in stories_range):
                # 处理分隔符，支持中文破折号和英文连字符
                separator = '–' if '–' in stories_range else '-'
                parts = stories_range.split(separator)
                if len(parts) == 2:
                    try:
                        stories = int(parts[0].strip())
                        stories_max = int(parts[1].strip())
                    except (ValueError, TypeError):
                        stories = None
                        stories_max = None
            else:
                # 单个值
                try:
                    stories = int(str(stories_range).strip())
                    stories_max = None
                except (ValueError, TypeError):
                    stories = None
                    stories_max = None
        if sqft_range:
            # 提取所有数字（忽略逗号），支持"From 1,416 Sq. Ft."、"1,416–2,000"等格式
            numbers = re.findall(r'\d[\d,]*', str(sqft_range))
            numbers = [int(n.replace(',', '')) for n in numbers]
            if len(numbers) >= 2:
                size_min, size_max = numbers[0], numbers[1]
            elif len(numbers) == 1:
                size_min = numbers[0]
                size_max = None
            else:
                size_min = size_max = None
        if bed_range:
            parts = re.split(r'[–-]', str(bed_range))
            if len(parts) == 2:
                try:
                    bedrooms = int(parts[0].strip())
                except Exception:
                    bedrooms = None
                try:
                    bedrooms_max = int(parts[1].strip())
                except Exception:
                    bedrooms_max = None
            elif len(parts) == 1:
                try:
                    bedrooms = int(parts[0].strip())
                except Exception:
                    bedrooms = None
                bedrooms_max = None
        if bath_range:
            parts = re.split(r'[–-]', str(bath_range))
            if len(parts) == 2:
                try:
                    bath_min = float(parts[0].strip())
                except Exception:
                    bath_min = None
                try:
                    bath_max = float(parts[1].strip())
                except Exception:
                    bath_max = None
            elif len(parts) == 1:
                try:
                    bath_min = float(parts[0].strip())
                except Exception:
                    bath_min = None
                bath_max = None
        # 经纬度类型安全处理，保留6位小数
        location = data.get('location', {})
        latitude = self.safe_float(location.get('latitude'), 'lat')
        longitude = self.safe_float(location.get('longitude'), 'lon')
        # 只从location字段采集city、state、county、zip，不再兜底其它字段
        city = location.get('city', '')
        state = location.get('state', '')
        county = location.get('county', '')
        zip_code = location.get('zip', '')
        # 处理car_garage字段，分隔符分离最小最大值，字段名与数据库一致
        car_garage_min, car_garage_max = None, None
        if car_garage:
            # 支持多种分隔符：-、–、,、/
            parts = re.split(r'[–\-,/]', str(car_garage))
            parts = [p.strip() for p in parts if p.strip()]
            if len(parts) >= 2:
                try:
                    car_garage_min = int(parts[0])
                except Exception:
                    car_garage_min = parts[0]
                try:
                    car_garage_max = int(parts[1])
                except Exception:
                    car_garage_max = parts[1]
            elif len(parts) == 1:
                try:
                    car_garage_min = int(parts[0])
                except Exception:
                    car_garage_min = parts[0]
                car_garage_max = None
        
        # 处理half_bath、tax_rate、hoa字段
        half_bath = details.get('half_bath')
        tax_rate_raw = details.get('tax_rate')
        hoa_raw = details.get('hoa')
        
        # 转换tax_rate为float，去除%符号
        tax_rate = None
        if tax_rate_raw:
            try:
                # 去除%符号和其他非数字字符，保留小数点
                tax_rate_str = re.sub(r'[^\d.]', '', str(tax_rate_raw))
                if tax_rate_str:
                    tax_rate = float(tax_rate_str)
            except (ValueError, TypeError):
                tax_rate = None
        
        # 转换hoa为float，去除$符号
        hoa = None
        if hoa_raw:
            try:
                # 去除$符号、逗号和其他非数字字符，保留小数点
                hoa_str = re.sub(r'[^\d.]', '', str(hoa_raw))
                if hoa_str:
                    hoa = float(hoa_str)
            except (ValueError, TypeError):
                hoa = None
        community_data = {
            'name': data.get('name', ''),
            'address': data.get('address', ''),
            'city': city,
            'state': state,
            'county': county,  # 只用location
            'zip': zip_code,
            'latitude': latitude,
            'longitude': longitude,
            'builder': BUILDER_ID,  # Lennar builder ID
            'website': url,  # 添加网站URL字段
            'additional_infomation': f"{data.get('description', '')}",
            'price': price_from_val,
            'price_max': price_max, # 添加price_max字段
            'additional_json': amenities_json,
            'size_min': size_min,
            'size_max': size_max,
            'bedrooms': bedrooms,
            'bedrooms_max': bedrooms_max,
            'bathrooms': bath_min,
            'bathrooms_max': bath_max,
            'car_garage': car_garage_min,  # 车库最小值
            'car_garage_max': car_garage_max,  # 车库最大值
            'stories': stories,
            'stories_max': stories_max,
            'half_bath': half_bath,  # 添加half_bath字段
            'tax_rate': tax_rate,  # 添加tax_rate字段（float类型）
            'hoa': hoa,  # 添加hoa字段（float类型）
            'nearby_json': nearby_json,  # 添加nearby_json字段
            'access_json': access_json,  # 添加access_json字段
            'dining_json': dining_json,  # 添加dining_json字段
            'status': 'APPROVED'  # 新增：社区入库时status默认为APPROVED
        }
        print(f"[社区入库前] address={community_data['address']}, latitude={community_data['latitude']}, longitude={community_data['longitude']}", flush=True)

        # 处理设施数据
        if 'amenities' in data and isinstance(data['amenities'], list):
            def string_exists(amenities, keywords):
                return any(any(kw.lower() in str(amenity.get('name', '')).lower() 
                            for kw in (keywords if isinstance(keywords, list) else [keywords]))
                        for amenity in data['amenities'])

            # 核心设施
            community_data.update({
                'swimming_pool': 1 if string_exists(data['amenities'], ['Swimming Pool', 'Pool', 'Heated Pool']) else 0,
                'club_house': 1 if string_exists(data['amenities'], ['Clubhouse', 'Club House', 'Cabana']) else 0,
                'fitness_center': 1 if string_exists(data['amenities'], ['Fitness Center', 'Exercise']) else 0,
                'playground': 1 if string_exists(data['amenities'], ['Playground', 'Tot Lot']) else 0,
                'tennis_court': 1 if string_exists(data['amenities'], 'Tennis Court') else 0,
                'pros_gate': 1 if string_exists(data['amenities'], 'Gated') else 0,
                'pros_park': 1 if string_exists(data['amenities'], ['Park', 'Greenspace', 'Dog park', 'Dog Park']) else 0,
                'pros_walking_trail': 1 if string_exists(data['amenities'], ['Trail', 'Nature Trails', 'Walking Trails', 'Greenway trails']) else 0,
                'pros_lagoon': 1 if string_exists(data['amenities'], ['Lagoon', 'MetroLagoon']) else 0,
                'pros_lake_creek_ponds': 1 if string_exists(data['amenities'], ['Lake', 'Creek', 'Pond', 'Ponds', 'Fishing Pond']) else 0,
                'pros_basketball_court': 1 if string_exists(data['amenities'], ['Basketball Court', 'Sport Court', 'Multipurpose Sports Field', 'Pickleball Court']) else 0,
                'pros_volleyball_court': 1 if string_exists(data['amenities'], 'Volleyball Court') else 0
            })
        else:
            print("Amenities数据格式错误或不存在")
            # 补全所有设施字段为0，防止SQL缺字段报错
            community_data.update({
                'swimming_pool': 0,
                'club_house': 0,
                'fitness_center': 0,
                'playground': 0,
                'tennis_court': 0,
                'pros_gate': 0,
                'pros_park': 0,
                'pros_walking_trail': 0,
                'pros_lagoon': 0,
                'pros_lake_creek_ponds': 0,
                'pros_basketball_court': 0,
                'pros_volleyball_court': 0
            })

        # 添加时间字段
        community_data.update({
            'created_at': datetime.now(),
            'updated_at': datetime.now()
        })

        # 处理 schools_json 字段
        schools_json = json.dumps(data['schools'], ensure_ascii=False) if 'schools' in data and isinstance(data['schools'], list) else '[]'
        community_data['schools_json'] = schools_json

        # 新增：处理planList和videos字段
        plan_json = json.dumps(data.get('planList', []), ensure_ascii=False)
        video_json = json.dumps(data.get('videos', []), ensure_ascii=False)
        community_data['plan_json'] = plan_json
        community_data['video_json'] = video_json

        if existing:
            # 已存在则update
            community_uuid = existing[0][0]
            update_query = """UPDATE community SET city=%(city)s, state=%(state)s, county=%(county)s, zip=%(zip)s, latitude=%(latitude)s, longitude=%(longitude)s, builder=%(builder)s, website=%(website)s, additional_infomation=%(additional_infomation)s, price=%(price)s, price_max=%(price_max)s, additional_json=%(additional_json)s, size_min=%(size_min)s, size_max=%(size_max)s, bedrooms=%(bedrooms)s, bedrooms_max=%(bedrooms_max)s, bathrooms=%(bathrooms)s, bathrooms_max=%(bathrooms_max)s, car_garage=%(car_garage)s, car_garage_max=%(car_garage_max)s, stories=%(stories)s, stories_max=%(stories_max)s, half_bath=%(half_bath)s, tax_rate=%(tax_rate)s, hoa=%(hoa)s, nearby_json=%(nearby_json)s, access_json=%(access_json)s, dining_json=%(dining_json)s, swimming_pool=%(swimming_pool)s, club_house=%(club_house)s, fitness_center=%(fitness_center)s, playground=%(playground)s, tennis_court=%(tennis_court)s, pros_gate=%(pros_gate)s, pros_park=%(pros_park)s, pros_walking_trail=%(pros_walking_trail)s, pros_lagoon=%(pros_lagoon)s, pros_lake_creek_ponds=%(pros_lake_creek_ponds)s, pros_basketball_court=%(pros_basketball_court)s, pros_volleyball_court=%(pros_volleyball_court)s, updated_at=%(updated_at)s, schools_json=%(schools_json)s, plan_json=%(plan_json)s, video_json=%(video_json)s, status=%(status)s WHERE uuid=%(uuid)s"""
            community_data['uuid'] = community_uuid
            self.db.execute_query(update_query, community_data, fetch_results=False)
        else:
            # 不存在才insert
            community_uuid = str(uuid.uuid4())
            community_data['uuid'] = community_uuid
            insert_query = """INSERT INTO community
                        (uuid, name, address, city, state, county, zip, latitude, 
                        longitude, builder, website, created_at, updated_at,
                        swimming_pool, club_house, fitness_center, playground,
                        tennis_court, pros_gate, pros_park, pros_walking_trail,
                        pros_lagoon, pros_lake_creek_ponds, pros_basketball_court,
                        pros_volleyball_court, additional_infomation, price, price_max, additional_json, size_min, size_max, bedrooms, bedrooms_max, bathrooms, bathrooms_max, car_garage, car_garage_max, stories, stories_max, half_bath, tax_rate, hoa, nearby_json, access_json, dining_json, schools_json, plan_json, video_json, status)
                        VALUES (%(uuid)s, %(name)s, %(address)s, %(city)s, %(state)s, %(county)s, %(zip)s,
                        %(latitude)s, %(longitude)s, %(builder)s, %(website)s, %(created_at)s,
                        %(updated_at)s, %(swimming_pool)s, %(club_house)s,
                        %(fitness_center)s, %(playground)s, %(tennis_court)s,
                        %(pros_gate)s, %(pros_park)s, %(pros_walking_trail)s,
                        %(pros_lagoon)s, %(pros_lake_creek_ponds)s,
                        %(pros_basketball_court)s, %(pros_volleyball_court)s,
                        %(additional_infomation)s, %(price)s, %(price_max)s, %(additional_json)s, %(size_min)s, %(size_max)s, %(bedrooms)s, %(bedrooms_max)s, %(bathrooms)s, %(bathrooms_max)s, %(car_garage)s, %(car_garage_max)s, %(stories)s, %(stories_max)s, %(half_bath)s, %(tax_rate)s, %(hoa)s, %(nearby_json)s, %(access_json)s, %(dining_json)s, %(schools_json)s, %(plan_json)s, %(video_json)s, %(status)s)"""
            self.db.execute_query(insert_query, community_data, return_id=True)

        # 处理图片：新社区或已存在但无图片的社区
        if 'images' in data:
            # 新社区直接处理图片，已存在的社区检查是否有图片
            if not existing or not self._has_images(community_uuid, 'community'):
                self._process_images(data['images'], 'community', community_uuid)
        
        return community_uuid

    def process_floorplan(self, data, community_uuid):
        # 处理户型数据
        check_query = """SELECT uuid FROM floorplan 
                       WHERE name = %s AND community_uuid = %s"""
        existing = self.db.execute_query(check_query, (data['name'], community_uuid))
        
        # 解析户型详情
        details = data.get('details', {})
        size = self.parse_size(details.get('sqft'))

        # 处理 stories 字段，支持 "2" 或 "1-2" 格式
        stories_raw = details.get('stories')
        stories = None
        stories_max = None
        if stories_raw:
            if isinstance(stories_raw, str) and ('–' in stories_raw or '-' in stories_raw):
                # 处理分隔符，支持中文破折号和英文连字符
                separator = '–' if '–' in stories_raw else '-'
                parts = stories_raw.split(separator)
                if len(parts) == 2:
                    try:
                        stories = int(parts[0].strip())
                        stories_max = int(parts[1].strip())
                    except (ValueError, TypeError):
                        stories = None
                        stories_max = None
            else:
                # 单个值
                try:
                    stories = int(str(stories_raw).strip())
                    stories_max = None
                except (ValueError, TypeError):
                    stories = None
                    stories_max = None

        # 兼容 beds/baths 可能为 "3" 或 "3–4" 或 "3bd" 格式
        beds = details.get('beds')
        if beds and isinstance(beds, str) and ('–' in beds or '-' in beds):
            sep = '–' if '–' in beds else '-'
            bedroom_num, bedrooms_max = beds.split(sep)
        else:
            bedroom_num = beds
            bedrooms_max = None
        # 解析一次即可
        bedroom_num = self.parse_bedrooms(bedroom_num)
        bedrooms_max = self.parse_bedrooms(bedrooms_max)

        baths = details.get('baths')
        if baths and isinstance(baths, str) and ('–' in baths or '-' in baths):
            sep = '–' if '–' in baths else '-'
            bathroom_num, bathroom_max = baths.split(sep)
        else:
            bathroom_num = baths
            bathroom_max = None
        # 解析一次即可
        bathroom_num = self.parse_bathrooms(bathroom_num)
        bathroom_max = self.parse_bathrooms(bathroom_max)



        # 优先取 details 里的 price 字段，其次取 data 顶层的 price 字段，安全转换为float
        raw_price = details.get('price') if details.get('price') is not None else data.get('price')
        price = self.safe_price(raw_price)
        description = data.get('description')
        # amenities json
        amenities_json = json.dumps(data.get('amenities', []), ensure_ascii=False)
        # 构建基础数据
        floorplan_data = {
            'uuid': None,
            'name': data['name'],
            'community_uuid': community_uuid,
            'home_type': details.get('home_type', ''),
            'size': size,
            'stories': stories,
            'stories_max': stories_max,  # 添加 stories_max 字段
            'bedroom_num': bedroom_num,  # 已经解析过，不再重复解析
            'bedrooms_max': bedrooms_max,  # 已经解析过，不再重复解析
            'bathroom_num': bathroom_num,  # 已经解析过，不再重复解析
            'bathrooms_max': bathroom_max,  # 已经解析过，不再重复解析
            'price': price,
            'description': description,
            'garage': self.parse_garage(details.get('car_garage', '')),
            'hoa': 0,
            'tax_rate': 0,
            'other_fee': 0,
            'available_date': None,
            'min_size': 0,
            'max_size': 0,
            'lot_size': 0,
            'deposit': 0,
            'earnest_money': 0,
            'monthly_cash_flow': 0,
            'min_rental': 0,  # 防止无默认值报错
            'created_at': datetime.now(),
            'updated_at': datetime.now(),
            'additional_json': amenities_json
        }
        # 用amenities替换includedFeatures
        amenities_desc = "Amenities:\n" + "\n".join(
            [f"- {str(f.get('description', f.get('name', '')))}" for f in data.get('amenities', [])])
        desc_lower = (data.get('description', '') or '').lower() + '\n' + amenities_desc.lower()  # 统一提前赋值
        # 更新 stories 字段（如果之前没有从 details 中获取到）
        if floorplan_data['stories'] is None:
            # 智能判断层数作为兜底
            stories = 1
            keywords = ["upper floor", "second floor", "2nd floor", "two-story", "two story"]
            if any(kw in desc_lower for kw in keywords):
                stories = 2
            floorplan_data['stories'] = stories

        floorplan_data.update({
            'washer': 'Y' if 'washer' in desc_lower else 'N',
            'dryer': 'Y' if 'dryer' in desc_lower else 'N',
            'refrigerator': 'Y' if 'refrigerator' in desc_lower else 'N',
            'microwave': 'Y' if 'microwave' in desc_lower else 'N',
            'dishwasher': 'Y' if 'dishwasher' in desc_lower else 'N',
            'carpet': 'Y' if 'carpet' in desc_lower else 'N',
            'hard_floor': 'Y' if any(kw in desc_lower for kw in ['hardwood', 'hard floor']) else 'N',
            'air_conditioning': 'Y' if any(kw in desc_lower for kw in ['air condition', 'ac']) else 'N',
            'heating': 'Y' if 'heat' in desc_lower else 'N'
        })
        if existing:
            floorplan_uuid = existing[0][0]
            floorplan_data['uuid'] = floorplan_uuid
            # 更新已存在户型
            update_query = """UPDATE floorplan SET home_type=%(home_type)s, size=%(size)s, stories=%(stories)s, stories_max=%(stories_max)s, bedroom_num=%(bedroom_num)s, bedrooms_max=%(bedrooms_max)s, bathroom_num=%(bathroom_num)s, bathrooms_max=%(bathrooms_max)s, price=%(price)s, description=%(description)s, garage=%(garage)s, hoa=%(hoa)s, tax_rate=%(tax_rate)s, other_fee=%(other_fee)s, available_date=%(available_date)s, min_size=%(min_size)s, max_size=%(max_size)s, lot_size=%(lot_size)s, deposit=%(deposit)s, earnest_money=%(earnest_money)s, monthly_cash_flow=%(monthly_cash_flow)s, min_rental=%(min_rental)s, created_at=%(created_at)s, updated_at=%(updated_at)s, additional_json=%(additional_json)s, washer=%(washer)s, dryer=%(dryer)s, refrigerator=%(refrigerator)s, microwave=%(microwave)s, dishwasher=%(dishwasher)s, carpet=%(carpet)s, hard_floor=%(hard_floor)s, air_conditioning=%(air_conditioning)s, heating=%(heating)s WHERE uuid=%(uuid)s"""
            self.db.execute_query(update_query, floorplan_data, fetch_results=False)
        else:
            floorplan_uuid = str(uuid.uuid4())
            floorplan_data['uuid'] = floorplan_uuid
            insert_query = """INSERT INTO floorplan 
                        (uuid, name, community_uuid, home_type, size, stories, stories_max,
                        bedroom_num, bedrooms_max, bathroom_num, bathrooms_max, price, description, garage,
                        hoa, tax_rate, other_fee, available_date, min_size,
                        max_size, lot_size, deposit, earnest_money, monthly_cash_flow,
                        min_rental,
                        washer, dryer, refrigerator, microwave, dishwasher,
                        carpet, hard_floor, air_conditioning, heating, created_at,
                        updated_at, additional_json)
                        VALUES (%(uuid)s, %(name)s, %(community_uuid)s, %(home_type)s, %(size)s,
                        %(stories)s, %(stories_max)s, %(bedroom_num)s, %(bedrooms_max)s, %(bathroom_num)s, %(bathrooms_max)s, %(price)s,
                        %(description)s, %(garage)s, %(hoa)s, %(tax_rate)s,
                        %(other_fee)s, %(available_date)s, %(min_size)s, %(max_size)s,
                        %(lot_size)s, %(deposit)s, %(earnest_money)s, %(monthly_cash_flow)s,
                        %(min_rental)s,
                        %(washer)s, %(dryer)s, %(refrigerator)s, %(microwave)s,
                        %(dishwasher)s, %(carpet)s, %(hard_floor)s, %(air_conditioning)s,
                        %(heating)s, %(created_at)s, %(updated_at)s, %(additional_json)s)"""
            self.db.execute_query(insert_query, floorplan_data, return_id=True)
        # 处理图片：新户型或已存在但无图片的户型
        if 'floorplan_images' in data:
            # 新户型直接处理图片，已存在的户型检查是否有图片
            if not existing or not self._has_images(floorplan_uuid, 'floorplan'):
                self._process_images(data['floorplan_images'], 'floorplan', floorplan_uuid)
        
        return floorplan_uuid
    def process_property(self, data, community_uuid, floorplan_uuid):
        """处理房源数据"""
        # 确保地址格式一致性，统一处理为去除前后空格并转小写
        normalized_address = (data.get('address', '') or '').strip()
        
        # title只取name，没有name就取address，不再兜底
        title = data.get('name') or normalized_address
        
        # 判断房源是否存在改为title和community_id是否一致
        check_query = """SELECT uuid FROM property WHERE title = %s AND community_uuid = %s"""
        existing = self.db.execute_query(check_query, (title, community_uuid))
        # 价格字段兼容 price，安全转换为float
        raw_price = data.get('price')
        listing_price = self.safe_price(raw_price)
        # 只从data中取city、state、county、zip
        city = data.get('city', '')
        state = data.get('state', '')
        county = data.get('county', '')
        zip_code = data.get('zip', '')
        # 归一化 status 字段
        raw_status = (data.get('status', '') or '').strip()
        status = self.normalize_property_status(raw_status)
        property_data = {
            'uuid': None,
            'address': normalized_address,
            'community_uuid': community_uuid,
            'floorplan_uuid': floorplan_uuid,
            'title': title,
            'description': data.get('description', ''),
            'status': status,
            'type': data.get('type', ''),
            'city': city,
            'state': state,
            'county': county,  # 新增county字段
            'zip': zip_code,
            'bedrooms': self.parse_bedrooms(data.get('beds', '')),
            'bathrooms': self.parse_bathrooms(data.get('baths', '')),
            'size': self.parse_size(data.get('sqft', '')),
            'lot_size': data.get('lot_size', 0),
            'latitude': self.safe_float(data.get('latitude'), 'lat'),
            'longitude': self.safe_float(data.get('longitude'), 'lon'),
            'listing_price': listing_price,
            'garage': self.parse_garage(data.get('car_garage') or data.get('garage', '')),
            'stories': self.parse_stories(data.get('stories', '')),
            'tax_rate': self.parse_tax_rate(data.get('taxes', '')),
            'property_tax': self.parse_property_tax(data.get('property_tax', '')),
            'home_insurance': self.parse_home_insurance(data.get('home_insurance', '')),
            'hoa': self.parse_hoa(data.get('hoa', '')),
            'created_at': datetime.now(),
            'updated_at': datetime.now(),
            'description_cn': data.get('description_cn', ''),
            'additional_json': json.dumps(data.get('amenities', []), ensure_ascii=False),
            'floor_material': data.get('floor_material', ''),
            'heat': data.get('heat', '')
        }
        if existing:
            property_uuid = existing[0][0]
            property_data['uuid'] = property_uuid
            # 更新已存在房源
            update_query = """UPDATE property SET title=%(title)s, description=%(description)s, status=%(status)s, type=%(type)s, city=%(city)s, state=%(state)s, county=%(county)s, zip=%(zip)s, bedrooms=%(bedrooms)s, bathrooms=%(bathrooms)s, size=%(size)s, lot_size=%(lot_size)s, latitude=%(latitude)s, longitude=%(longitude)s, listing_price=%(listing_price)s, tax_rate=%(tax_rate)s, property_tax=%(property_tax)s, home_insurance=%(home_insurance)s, hoa=%(hoa)s, garage=%(garage)s, stories=%(stories)s, community_uuid=%(community_uuid)s, floorplan_uuid=%(floorplan_uuid)s, updated_at=%(updated_at)s, description_cn=%(description_cn)s, additional_json=%(additional_json)s, floor_material=%(floor_material)s, heat=%(heat)s WHERE uuid=%(uuid)s"""
            self.db.execute_query(update_query, property_data, fetch_results=False)
            print(f"更新已存在房源: property_uuid={property_uuid}, address={data.get('address')}", flush=True)
        else:
            property_uuid = str(uuid.uuid4())
            property_data['uuid'] = property_uuid
            insert_query = """INSERT INTO property
                        (uuid, address, community_uuid, floorplan_uuid, title, 
                        description, status, type, city, state, county, zip,
                        bedrooms, bathrooms, size, lot_size, latitude,
                        longitude, listing_price, tax_rate, property_tax, home_insurance, hoa, garage, stories, created_at, updated_at, description_cn, additional_json, floor_material, heat)
                        VALUES (%(uuid)s, %(address)s, %(community_uuid)s, %(floorplan_uuid)s, %(title)s, 
                        %(description)s, %(status)s, %(type)s, %(city)s, %(state)s, %(county)s, %(zip)s,
                        %(bedrooms)s, %(bathrooms)s, %(size)s, %(lot_size)s, %(latitude)s,
                        %(longitude)s, %(listing_price)s, %(tax_rate)s, %(property_tax)s, %(home_insurance)s, %(hoa)s, %(garage)s, %(stories)s, 
                        %(created_at)s, %(updated_at)s, %(description_cn)s, %(additional_json)s, %(floor_material)s, %(heat)s)"""
            try:
                self.db.execute_query(insert_query, property_data, return_id=True)
                print(f"property_uuid: {property_uuid}", flush=True)
            except Exception as e:
                print(f"[异常] address={data.get('address')}, latitude={property_data.get('latitude') if 'property_data' in locals() else None}, longitude={property_data.get('longitude') if 'property_data' in locals() else None}", flush=True)
                print(f"property入库异常: {e}", flush=True)
                raise
        # 处理图片：新房源或已存在但无图片的房源
        if 'images' in data:
            # 新房源直接处理图片，已存在的房源检查是否有图片
            if not existing or not self._has_images(property_uuid, 'property'):
                self._process_images(data['images'], 'property', property_uuid)

        return property_uuid

    def _has_images(self, real_id, image_type):
        """
        检查指定实体是否已有图片入库
        
        Args:
            real_id: 实体UUID（社区/户型/房源）
            image_type: 图片类型（'community'/'floorplan'/'property'）
            
        Returns:
            bool: True表示已有图片，False表示无图片
        """
        check_query = "SELECT COUNT(*) FROM image_listing WHERE real_id=%s AND image_type=%s"
        result = self.db.execute_query(check_query, (real_id, image_type.upper()))
        return result and result[0][0] > 0
    
    def _process_images(self, images, image_type, real_id):
        if real_id is None:
            print(f"[警告] real_id为None，跳过{image_type}图片插入！")
            return
        for img_data in images:
            try:
                # 处理不同格式的图片数据
                if isinstance(img_data, dict):
                    # 提取名称和URL
                    name = img_data.get('name', '')
                    url = img_data.get('url') or img_data.get('image_url')
                elif isinstance(img_data, str):
                    # 字符串格式处理
                    name = os.path.basename(img_data.strip(' `'))
                    url = img_data.strip(' `')
                else:
                    print(f"未知的图片格式: {type(img_data)}")
                    continue

                if not url:
                    print(f"缺少图片URL: {img_data}")
                    continue

                # 清理URL
                url = url.strip(' `').replace('ar_1.0,', '')  # 移除固定比例参数
                filename = os.path.basename(urlparse(url).path)
                
                # 生成有意义的标题
                title = f"{name}" if name else f"{image_type.capitalize()}Image {filename}"
                
                public_url = url
                # 只保存 S3 链接
                if not public_url or 'amazonaws.com' not in public_url:
                    continue
                if public_url:
                    # 查重：real_id+image_type+src
                    check_query = "SELECT id FROM image_listing WHERE real_id=%s AND image_type=%s AND src=%s"
                    existing = self.db.execute_query(check_query, (real_id, image_type.upper(), public_url))
                    if existing:
                        continue
                    query = """INSERT INTO image_listing 
                            (real_id, image_type, title, src, user_entered)
                            VALUES (%s, %s, %s, %s, %s)"""
                    self.db.execute_query(query, (
                        real_id, 
                        image_type.upper(),
                        title,  # 使用组合后的标题
                        public_url, 
                        3602
                    ), return_id=True)
            except Exception as e:
                print(f"图片处理失败: {e}")

def get_community_snapshot(community_uuid, main_connection):
    """
    获取社区当前状态快照
    
    Args:
        community_uuid: 社区UUID
        main_connection: 主数据库连接
        
    Returns:
        dict: 包含户型和房源信息的快照
    """
    snapshot = {
        "floorplans": [],
        "properties": []
    }
    
    if not community_uuid:
        return snapshot
    
    cursor = main_connection.cursor(buffered=True)
    
    try:
        # 获取户型信息
        cursor.execute(
            "SELECT uuid, name FROM floorplan WHERE community_uuid = %s ORDER BY name",
            (community_uuid,)
        )
        floorplans = cursor.fetchall()
        for uuid, name in floorplans:
            snapshot["floorplans"].append({
                "name": name,
                "uuid": uuid
            })
        
        # 获取房源信息
        cursor.execute(
            """SELECT uuid, title, status, listing_price FROM property 
               WHERE community_uuid = %s ORDER BY title""",
            (community_uuid,)
        )
        properties = cursor.fetchall()
        for uuid, title, status, listing_price in properties:
            snapshot["properties"].append({
                "title": title,
                "uuid": uuid,
                "status": status,
                "price": float(listing_price) if listing_price else None
            })
            
    except Exception as e:
        print(f"获取社区快照失败: {e}")
    finally:
        cursor.close()
    
    return snapshot

def compare_snapshots(before_snapshot, after_snapshot):
    """
    对比两个快照，生成变化报告
    
    Args:
        before_snapshot: 更新前快照
        after_snapshot: 更新后快照
        
    Returns:
        dict: 变化报告
    """
    # 创建查找字典
    before_floorplans = {fp["name"]: fp for fp in before_snapshot["floorplans"]}
    after_floorplans = {fp["name"]: fp for fp in after_snapshot["floorplans"]}
    
    before_properties = {prop["title"]: prop for prop in before_snapshot["properties"]}
    after_properties = {prop["title"]: prop for prop in after_snapshot["properties"]}
    
    # 合并所有户型和房源
    all_floorplan_names = set(before_floorplans.keys()) | set(after_floorplans.keys())
    all_property_titles = set(before_properties.keys()) | set(after_properties.keys())
    
    merged_floorplans = []
    merged_properties = []
    
    # 处理户型变化
    for name in sorted(all_floorplan_names):
        before_fp = before_floorplans.get(name)
        after_fp = after_floorplans.get(name)
        
        if before_fp and after_fp:
            # 存在于前后，无变化
            merged_floorplans.append({
                "name": name,
                "uuid": after_fp["uuid"],
                "change_status": "unchanged"
            })
        elif before_fp and not after_fp:
            # 删除
            merged_floorplans.append({
                "name": name,
                "uuid": before_fp["uuid"],
                "change_status": "removed"
            })
        elif not before_fp and after_fp:
            # 新增
            merged_floorplans.append({
                "name": name,
                "uuid": after_fp["uuid"],
                "change_status": "added"
            })
    
    # 处理房源变化
    for title in sorted(all_property_titles):
        before_prop = before_properties.get(title)
        after_prop = after_properties.get(title)
        
        if before_prop and after_prop:
            # 存在于前后，检查状态和价格变化
            status_changed = before_prop["status"] != after_prop["status"]
            
            # 价格比较，处理None值和浮点数精度问题
            before_price = before_prop["price"]
            after_price = after_prop["price"]
            
            if before_price is None and after_price is None:
                price_changed = False
            elif before_price is None or after_price is None:
                price_changed = True
            else:
                # 使用小的容差来比较浮点数
                price_changed = abs(float(before_price) - float(after_price)) > 0.01
            
            change_status = "unchanged"
            change_description = ""
            
            if status_changed and price_changed:
                change_status = "status_and_price_changed"
                before_price_str = f"${before_prop['price']:,.0f}" if before_prop['price'] else "无价格"
                after_price_str = f"${after_prop['price']:,.0f}" if after_prop['price'] else "无价格"
                change_description = f"状态: {before_prop['status']} → {after_prop['status']}, 价格: {before_price_str} → {after_price_str}"
            elif status_changed:
                change_status = "status_changed"
                change_description = f"状态: {before_prop['status']} → {after_prop['status']}"
            elif price_changed:
                change_status = "price_changed"
                before_price_str = f"${before_prop['price']:,.0f}" if before_prop['price'] else "无价格"
                after_price_str = f"${after_prop['price']:,.0f}" if after_prop['price'] else "无价格"
                change_description = f"价格: {before_price_str} → {after_price_str}"
            
            merged_properties.append({
                "title": title,
                "uuid": after_prop["uuid"],
                "status": after_prop["status"],
                "price": after_prop["price"],
                "change_status": change_status,
                "change_description": change_description if change_description else None
            })
            
        elif before_prop and not after_prop:
            # 删除
            merged_properties.append({
                "title": title,
                "uuid": before_prop["uuid"],
                "status": before_prop["status"],
                "price": before_prop["price"],
                "change_status": "removed"
            })
        elif not before_prop and after_prop:
            # 新增
            merged_properties.append({
                "title": title,
                "uuid": after_prop["uuid"],
                "status": after_prop["status"],
                "price": after_prop["price"],
                "change_status": "added"
            })
    
    # 统计变化
    floorplan_stats = {"added": 0, "removed": 0, "unchanged": 0}
    property_stats = {"added": 0, "removed": 0, "status_changed": 0, "price_changed": 0, "status_and_price_changed": 0, "unchanged": 0}
    
    for fp in merged_floorplans:
        floorplan_stats[fp["change_status"]] += 1
    
    for prop in merged_properties:
        property_stats[prop["change_status"]] += 1
    
    total_changes = (floorplan_stats["added"] + floorplan_stats["removed"] + 
                    property_stats["added"] + property_stats["removed"] + 
                    property_stats["status_changed"] + property_stats["price_changed"] + 
                    property_stats["status_and_price_changed"])
    
    has_changes = total_changes > 0
    
    return {
        "has_changes": has_changes,
        "merged_floorplans": merged_floorplans,
        "merged_properties": merged_properties,
        "summary": {
            "total_changes": total_changes,
            "floorplans": floorplan_stats,
            "properties": property_stats
        }
    }

def generate_note_json(import_time, comparison_result):
    """
    生成note字段的JSON数据
    
    Args:
        import_time: 导入时间
        comparison_result: 对比结果
        
    Returns:
        str: JSON字符串
    """
    note_data = {
        "import_time": import_time,
        "has_changes": comparison_result["has_changes"],
        "floorplans": comparison_result["merged_floorplans"],
        "properties": comparison_result["merged_properties"],
        "summary": comparison_result["summary"]
    }
    
    return json.dumps(note_data, ensure_ascii=False, indent=2)

def import_and_update_cache(json_file_path, data, s3_json_url):
    """
    完整的导入流程：导入数据到MySQL并更新community_cache表及统计数据并更新update_log表
    
    Args:
        json_file_path: JSON文件路径
        data: JSON数据
        s3_json_url: S3上的JSON文件URL
        
    Returns:
        bool: 导入是否成功
    """
    status = 1
    before_snapshot = None
    after_snapshot = None
    comparison_result = None
    community_uuid = None
    floorplan_uuids = []
    property_uuids = []
    
    main_connection = None
    try:
        print(f"开始导入到MySQL: {json_file_path}")
        
        # 使用连接池创建主数据库连接用于快照获取
        main_pool = DBConnector.get_main_pool()
        main_connection = main_pool.get_connection()
        
        # 直接调用导入逻辑，而不是通过subprocess
        with open(json_file_path, 'r', encoding='utf-8') as f:
            community_data = json.load(f)
        
        importer = CommunityImporter()
        
        # 检查社区是否已存在，获取导入前快照（使用三层判断：URL → name+zip → name+address）
        name = (data.get('name', '') or '').strip().lower()
        address = (data.get('address', '') or '').strip().lower()
        url = (data.get('url', '') or '').strip()
        
        # 从 location 对象中获取 zip_code
        location = data.get('location', {})
        zip_code = (location.get('zip', '') or '').strip()
        
        cursor = main_connection.cursor(buffered=True)
        community_uuid = None
        
        # 1. 优先用 URL + builder 判断
        if url:
            cursor.execute("""SELECT uuid FROM community WHERE website = %s AND builder = %s""", (url, BUILDER_ID))
            existing_community = cursor.fetchone()
            if existing_community:
                community_uuid = existing_community[0]
                print(f"通过URL+builder找到已存在社区: {url}")
        
        # 2. 如果URL没找到，用 name + zip + builder 判断
        if not community_uuid and name and zip_code:
            cursor.execute("""SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND zip = %s AND builder = %s""", (name, zip_code, BUILDER_ID))
            existing_community = cursor.fetchone()
            if existing_community:
                community_uuid = existing_community[0]
                print(f"通过name+zip+builder找到已存在社区: {name} + {zip_code}")
        
        # 3. 如果还没找到，用 name + address + builder 判断
        if not community_uuid and name and address:
            cursor.execute("""SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND LOWER(TRIM(address)) = %s AND builder = %s""", (name, address, BUILDER_ID))
            existing_community = cursor.fetchone()
            if existing_community:
                community_uuid = existing_community[0]
                print(f"通过name+address+builder找到已存在社区: {name} + {address}")
        
        cursor.close()
        
        if community_uuid:
            print(f"社区已存在，获取导入前快照: {community_uuid}")
            before_snapshot = get_community_snapshot(community_uuid, main_connection)
        else:
            print("新社区，无需获取导入前快照")
            before_snapshot = {"floorplans": [], "properties": []}
        
        # 处理社区数据
        try:
            community_uuid = importer.process_community(community_data)
            print(f"社区处理完成: {community_uuid}")
        except Exception as e:
            print(f"社区处理失败: {str(e)}")
            log_error('community', community_data, e, {
                'json_file': json_file_path,
                'builder_id': BUILDER_ID
            })
            raise  # 社区处理失败，无法继续
        
        # 处理户型数据，收集本次入库的户型UUID
        floorplan_name_to_uuid = {}
        floorplan_uuids = []  # 记录本次入库的户型UUID
        floorplan_errors = 0
        if 'homeplans' in community_data:
            for floorplan in community_data['homeplans']:
                try:
                    floorplan_uuid = importer.process_floorplan(floorplan, community_uuid)
                    floorplan_name_to_uuid[floorplan.get('name')] = floorplan_uuid
                    floorplan_uuids.append(floorplan_uuid)  # 收集UUID
                except Exception as e:
                    print(f"户型处理失败: {str(e)}")
                    floorplan_errors += 1
                    log_error('floorplan', floorplan, e, {
                        'community_uuid': community_uuid,
                        'community_name': community_data.get('name', 'N/A'),
                        'json_file': json_file_path
                    })
            print(f"户型处理完成: 成功{len(floorplan_uuids)}个, 失败{floorplan_errors}个, 总计{len(community_data['homeplans'])}个")
        
        # 处理房源数据，收集本次入库的房源UUID
        processed_property_titles = []  # 记录JSON中处理过的房源title
        property_uuids = []  # 记录本次入库的房源UUID
        property_errors = 0
        if 'homesites' in community_data:
            for property_data in community_data['homesites']:
                try:
                    # 通过名称等方式找到 floorplan_uuid
                    plan_names = [property_data.get('plan'), property_data.get('plan_name'), property_data.get('floorplan')]
                    plan_names = [p for p in plan_names if p]
                    floorplan_uuid = None
                    for pname in plan_names:
                        if pname in floorplan_name_to_uuid:
                            floorplan_uuid = floorplan_name_to_uuid[pname]
                            break
                    print(f"处理房源: {property_data.get('address')}, 关联的户型UUID: {floorplan_uuid}")
                    property_uuid = importer.process_property(property_data, community_uuid, floorplan_uuid)
                    
                    # 只有成功返回UUID才添加到列表
                    if property_uuid:
                        property_uuids.append(property_uuid)  # 收集UUID
                        
                        # 记录处理过的房源title
                        title = property_data.get('name') or (property_data.get('address', '') or '').strip()
                        if title:
                            processed_property_titles.append(title)
                    else:
                        print(f"警告: 房源处理返回空UUID: {property_data.get('address')}")
                        property_errors += 1
                        # 记录空UUID错误
                        log_error('property', property_data, Exception("返回空UUID"), {
                            'community_uuid': community_uuid,
                            'community_name': community_data.get('name', 'N/A'),
                            'floorplan_uuid': floorplan_uuid,
                            'json_file': json_file_path
                        })
                        
                except Exception as e:
                    print(f"房源处理失败: {str(e)}")
                    property_errors += 1
                    log_error('property', property_data, e, {
                        'community_uuid': community_uuid,
                        'community_name': community_data.get('name', 'N/A'),
                        'floorplan_uuid': floorplan_uuid if 'floorplan_uuid' in locals() else None,
                        'json_file': json_file_path
                    })
            print(f"房源处理完成: 成功{len(property_uuids)}个, 失败{property_errors}个, 总计{len(community_data['homesites'])}个")
        
        # 将数据库中存在但不在JSON中的非Sold状态房源标记为Sold
        try:
            # 查询该社区下所有非Sold状态的房源
            query_existing = """SELECT uuid, title, status FROM property 
                              WHERE community_uuid = %s AND status != 'Sold'"""
            existing_properties = importer.db.execute_query(query_existing, (community_uuid,))
            
            if existing_properties:
                sold_count = 0
                for prop_uuid, prop_title, prop_status in existing_properties:
                    # 如果房源不在JSON中，标记为Sold
                    if prop_title not in processed_property_titles:
                        update_sold_query = """UPDATE property SET status = 'Sold', updated_at = %s 
                                             WHERE uuid = %s"""
                        importer.db.execute_query(update_sold_query, (datetime.now(), prop_uuid), fetch_results=False)
                        sold_count += 1
                        print(f"房源已标记为Sold: {prop_title} (原状态: {prop_status})")
                
                if sold_count > 0:
                    print(f"共有 {sold_count} 个房源被标记为Sold（不在JSON中的非Sold房源）")
        except Exception as e:
            print(f"标记Sold状态失败: {str(e)}")

        # 获取导入后快照
        print("获取导入后快照")
        after_snapshot = get_community_snapshot(community_uuid, main_connection)
        
        # 对比快照，生成变化报告
        comparison_result = compare_snapshots(before_snapshot, after_snapshot)
        print(f"变化检测完成，有变化: {comparison_result['has_changes']}")
        
        print(f"导入完成: {json_file_path}")
        
    except Exception as import_exc:
        print(f"导入MySQL失败: {import_exc}")
        import traceback
        traceback.print_exc()
        status = 0
    
    # 更新community_cache表及统计数据并更新update_log表
    # 注意：update_community_cache_and_log 内部会处理 archive_no 的更新
    try:
        update_community_cache_and_log(data, s3_json_url, status, comparison_result, main_connection, community_uuid, floorplan_uuids, property_uuids)
    except Exception as e:
        print(f"更新community_cache表失败: {e}")
        status = 0
    finally:
        # 确保数据库连接被正确关闭
        if 'importer' in locals() and importer:
            importer.close()
        if main_connection and main_connection.is_connected():
            main_connection.close()
    
    return status == 1

def get_and_update_archive_no(data, log_connection, community_uuid):
    """
    获取并更新归档编号
    
    注意：此函数已废弃，archive_no 的更新已整合到 update_community_cache_and_log 函数中
    保留此函数仅为向后兼容
    
    Args:
        data: JSON数据
        log_connection: 日志数据库连接
        community_uuid: 社区UUID
        
    Returns:
        int: 归档编号
    """
    print("警告: get_and_update_archive_no 函数已废弃，请使用 update_community_cache_and_log")
    try:
        builder_id = BUILDER_ID
        url = data.get('url', None)
        
        log_cursor = log_connection.cursor(buffered=True)
        
        # 查询当前的 archive_no
        log_cursor.execute(
            "SELECT archive_no FROM community_cache WHERE builder=%s AND url=%s",
            (builder_id, url)
        )
        row = log_cursor.fetchone()
        log_cursor.close()
        
        if row and row[0]:
            return row[0]
        else:
            return 1
        
    except Exception as e:
        print(f"获取归档编号失败: {e}")
        import traceback
        traceback.print_exc()
        return None

def update_community_cache_and_log(data, s3_json_url, status, comparison_result=None, main_connection=None, community_uuid=None, floorplan_uuids=None, property_uuids=None):
    """
    更新community_cache表及统计数据并更新update_log表
    
    Args:
        data: JSON数据
        s3_json_url: S3上的JSON文件URL
        status: 导入状态 (0失败, 1成功)
        comparison_result: 对比结果
        main_connection: 主数据库连接
        community_uuid: 社区UUID
        floorplan_uuids: 户型UUID列表（用于归档）
        property_uuids: 房源UUID列表（用于归档）
    """
    try:
        # 使用连接池创建数据库连接 - 使用LOG数据库配置
        log_pool = DBConnector.get_log_pool()
        log_connection = log_pool.get_connection()
        
        # 如果没有传入主数据库连接，则从连接池获取新的连接
        should_close_main_connection = False
        if main_connection is None:
            main_pool = DBConnector.get_main_pool()
            main_connection = main_pool.get_connection()
            should_close_main_connection = True
        
        builder_id = BUILDER_ID
        name = data.get('name', None)
        address = data.get('address', None)
        url = data.get('url', None)
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
        
        # 确定 update_status 和生成 note
        update_status = 0  # 默认无变化
        note = ""
        
        if comparison_result:
            update_status = 1 if comparison_result["has_changes"] else 0
            note = generate_note_json(now, comparison_result)
        else:
            # 如果没有对比结果（可能是导入失败），生成简单的note
            note = json.dumps({
                "import_time": now,
                "has_changes": False,
                "floorplans": [],
                "properties": [],
                "summary": {
                    "total_changes": 0,
                    "floorplans": {"added": 0, "removed": 0, "unchanged": 0},
                    "properties": {"added": 0, "removed": 0, "status_changed": 0, "price_changed": 0, "status_and_price_changed": 0, "unchanged": 0}
                }
            }, ensure_ascii=False)
        
        # 更新community_cache表
        log_cursor = log_connection.cursor(buffered=True)
        
        # 查询是否已存在
        log_cursor.execute(
            "SELECT id FROM community_cache WHERE builder=%s AND url=%s",
            (builder_id, url)
        )
        row = log_cursor.fetchone()
        community_cache_id = None
        
        # 如果没有传入community_uuid，则从数据库查询（使用三层判断逻辑）
        if community_uuid is None:
            try:
                url = data.get('url', '').strip()
                # 从 location 对象中获取 zip_code
                location = data.get('location', {})
                zip_code = location.get('zip', '').strip()
                
                stats_cursor = main_connection.cursor(buffered=True)
                
                # 1. 优先用 URL + builder 判断
                if url:
                    stats_cursor.execute("""SELECT uuid FROM community WHERE website = %s AND builder = %s""", (url, builder_id))
                    community_row = stats_cursor.fetchone()
                    if community_row:
                        community_uuid = community_row[0]
                        print(f"通过URL+builder找到社区uuid: {url}")
                
                # 2. 如果URL没找到，用 name + zip + builder 判断
                if not community_uuid and name and zip_code:
                    stats_cursor.execute(
                        """SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND zip = %s AND builder = %s""",
                        (name.strip().lower(), zip_code, builder_id)
                    )
                    community_row = stats_cursor.fetchone()
                    if community_row:
                        community_uuid = community_row[0]
                        print(f"通过name+zip+builder找到社区uuid: {name} + {zip_code}")
                
                # 3. 如果还没找到，用 name + address + builder 判断
                if not community_uuid and name and address:
                    stats_cursor.execute(
                        """SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND LOWER(TRIM(address)) = %s AND builder = %s""",
                        (name.strip().lower(), address.strip().lower(), builder_id)
                    )
                    community_row = stats_cursor.fetchone()
                    if community_row:
                        community_uuid = community_row[0]
                        print(f"通过name+address+builder找到社区uuid: {name} + {address}")
                
                stats_cursor.close()
            except Exception as e:
                print(f"获取社区uuid失败: {e}")
                community_uuid = None

        # 处理 archive_no（统一在这里处理，避免重复更新）
        current_archive_no = 0
        new_archive_no = 1
        if row:
            community_cache_id = row[0]
            # 查询当前的 archive_no
            log_cursor.execute(
                "SELECT archive_no FROM community_cache WHERE id=%s",
                (community_cache_id,)
            )
            archive_row = log_cursor.fetchone()
            current_archive_no = archive_row[0] if archive_row and archive_row[0] else 0
            
            # 更新时 archive_no + 1
            new_archive_no = current_archive_no + 1
            
            log_cursor.execute(
                """UPDATE community_cache 
                   SET name=%s, address=%s, json_url=%s, update_time=%s, status=%s, update_status=%s, uuid=%s, archive_no=%s 
                   WHERE id=%s""",
                (name, address, s3_json_url, now, status, update_status, community_uuid, new_archive_no, community_cache_id)
            )
            print(f"更新 archive_no: {current_archive_no} → {new_archive_no}")
        else:
            # 新社区，archive_no = 1
            new_archive_no = 1
            
            log_cursor.execute(
                """INSERT INTO community_cache 
                   (builder, name, address, url, json_url, created_time, update_time, status, update_status, uuid, archive_no) 
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (builder_id, name, address, url, s3_json_url, now, now, status, update_status, community_uuid, new_archive_no)
            )
            # 获取插入的ID
            log_cursor.execute("SELECT LAST_INSERT_ID()")
            result = log_cursor.fetchone()
            if result:
                community_cache_id = result[0]
            print(f"新社区 archive_no: {new_archive_no}")
        
        # 归档本次入库的数据到日志数据库（在更新archive_no之后立即归档）
        if community_uuid and new_archive_no and floorplan_uuids is not None and property_uuids is not None:
            try:
                # 重要：在归档前，刷新主库连接以确保能看到最新提交的数据
                # 原因：importer.db 和 main_connection 是两个独立的连接
                # importer.db 已经 commit 了数据，需要刷新 main_connection 的事务状态
                print("刷新主库连接，确保能看到最新数据...")
                
                # 确保连接有效
                try:
                    main_connection.ping(reconnect=True, attempts=3, delay=1)
                except Exception as ping_error:
                    print(f"警告: 连接检查失败，尝试重新连接: {ping_error}")
                    main_connection.reconnect()
                
                # 刷新事务状态
                main_connection.commit()  # 提交当前事务（如果有），下次查询会建立新快照
                
                print(f"开始归档: 社区={community_uuid}, 户型={len(floorplan_uuids)}个, 房源={len(property_uuids)}个, archive_no={new_archive_no}")
                # 复用 main_connection，避免创建新连接
                archive_data_to_log_db(community_uuid, floorplan_uuids, property_uuids, new_archive_no, main_connection, log_connection)
            except Exception as archive_exc:
                print(f"归档数据失败: {archive_exc}")
                import traceback
                traceback.print_exc()
        
        log_connection.commit()
        print(f"community_cache表已更新: builder={builder_id}, url={url}, status={status}, update_status={update_status}, archive_no={new_archive_no}")
        
        # 统计数据并更新update_log表
        if community_cache_id:
            try:
                # 复用之前查询的 community_uuid，避免重复查询
                if not community_uuid:
                    print(f"警告: 未找到社区UUID，使用默认统计数据")
                    floorplan_count = 0
                    property_count = 0
                    property_sale = 0
                    property_coming = 0
                    property_sold = 0
                else:
                    # 复用 main_connection 进行统计查询（已经在归档前刷新过）
                    stats_cursor = main_connection.cursor(buffered=True)
                    
                    # 从数据库统计户型数量
                    stats_cursor.execute(
                        "SELECT COUNT(*) FROM floorplan WHERE community_uuid = %s",
                        (community_uuid,)
                    )
                    floorplan_count = stats_cursor.fetchone()[0]
                    
                    # 从数据库统计房源数量及状态
                    stats_cursor.execute(
                        """SELECT COUNT(*), 
                                  SUM(CASE WHEN status = 'For Sale' THEN 1 ELSE 0 END) as sale_count,
                                  SUM(CASE WHEN status = 'Coming Soon' THEN 1 ELSE 0 END) as coming_count,
                                  SUM(CASE WHEN status = 'Sold' THEN 1 ELSE 0 END) as sold_count
                           FROM property WHERE community_uuid = %s""",
                        (community_uuid,)
                    )
                    property_stats = stats_cursor.fetchone()
                    property_count = property_stats[0] if property_stats else 0
                    property_sale = property_stats[1] if property_stats and property_stats[1] else 0
                    property_coming = property_stats[2] if property_stats and property_stats[2] else 0
                    property_sold = property_stats[3] if property_stats and property_stats[3] else 0
                    
                    # 关闭游标（但不关闭连接，因为是复用的）
                    stats_cursor.close()
                
                # 使用变化检测生成的note，如果没有则为首次入库生成相应格式
                if comparison_result:
                    # 使用变化检测的详细JSON作为note
                    update_log_note = note
                else:
                    # 如果没有变化检测结果，为首次入库生成相应的JSON格式
                    if community_uuid:
                        # 获取入库后的户型和房源信息，标记为首次入库
                        first_import_floorplans = []
                        first_import_properties = []
                        
                        # 户型信息
                        main_cursor.execute(
                            "SELECT uuid, name FROM floorplan WHERE community_uuid = %s ORDER BY name",
                            (community_uuid,)
                        )
                        floorplans = main_cursor.fetchall()
                        for fp_uuid, fp_name in floorplans:
                            first_import_floorplans.append({
                                "name": fp_name,
                                "uuid": fp_uuid,
                                "change_status": "added"  # 首次入库，标记为新增
                            })
                        
                        # 房源信息
                        main_cursor.execute(
                            "SELECT uuid, title, status, listing_price FROM property WHERE community_uuid = %s ORDER BY title",
                            (community_uuid,)
                        )
                        properties = main_cursor.fetchall()
                        for prop_uuid, prop_title, prop_status, prop_price in properties:
                            first_import_properties.append({
                                "title": prop_title,
                                "uuid": prop_uuid,
                                "status": prop_status,
                                "price": float(prop_price) if prop_price else None,
                                "change_status": "added"  # 首次入库，标记为新增
                            })
                        
                        # 生成首次入库的统计
                        first_import_summary = {
                            "total_changes": len(first_import_floorplans) + len(first_import_properties),
                            "floorplans": {
                                "added": len(first_import_floorplans),
                                "removed": 0,
                                "unchanged": 0
                            },
                            "properties": {
                                "added": len(first_import_properties),
                                "removed": 0,
                                "status_changed": 0,
                                "price_changed": 0,
                                "status_and_price_changed": 0,
                                "unchanged": 0
                            }
                        }
                        
                        # 生成首次入库的JSON格式note
                        first_import_note = {
                            "import_time": now,
                            "has_changes": True,  # 首次入库算作有变化
                            "floorplans": first_import_floorplans,
                            "properties": first_import_properties,
                            "summary": first_import_summary
                        }
                        
                        update_log_note = json.dumps(first_import_note, ensure_ascii=False, indent=2)
                    else:
                        # 社区不存在，记录导入失败信息
                        update_log_note = f"社区导入失败: 未找到社区 '{name}' 在地址 '{address}'"
                
                # 插入update_log表
                log_cursor.execute(
                    """INSERT INTO update_log 
                       (builder, community_id, floorplan_count, property_count, 
                        property_sale, property_coming, property_sold, note, created_time) 
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                    (builder_id, community_cache_id, floorplan_count, property_count,
                     property_sale, property_coming, property_sold, update_log_note, now)
                )
                
                log_connection.commit()
                print(f"update_log表已更新: community_id={community_cache_id}, "
                      f"户型={floorplan_count}, 房源={property_count} "
                      f"(For Sale={property_sale}, Coming Soon={property_coming}, Sold={property_sold})")
                
                # 更新房源价格历史记录（复用 main_connection）
                if community_uuid:
                    update_property_price_history(data, community_cache_id, community_uuid, main_connection, log_connection)
                
            except Exception as log_exc:
                print(f"更新update_log表失败: {log_exc}")
        
        # 关闭游标（连接在finally块中关闭）
        if log_cursor:
            log_cursor.close()
            
    except Exception as e:
        print(f"更新community_cache表失败: {e}")
    finally:
        # 确保连接被关闭
        if 'log_connection' in locals() and log_connection and log_connection.is_connected():
            try:
                log_connection.close()
            except:
                pass
        # 只有当我们创建了新连接时才关闭主数据库连接
        if 'should_close_main_connection' in locals() and should_close_main_connection:
            if 'main_connection' in locals() and main_connection and main_connection.is_connected():
                try:
                    main_connection.close()
                except:
                    pass

def update_property_price_history(data, community_cache_id, community_uuid, main_connection, log_connection):
    """
    更新房源价格历史记录到日志库的property表
    注意：房源信息使用主库中已入库的状态，而不是JSON文件的原始状态
    
    Args:
        data: JSON数据
        community_cache_id: community_cache表的ID
        community_uuid: 社区UUID
        main_connection: 主数据库连接（复用）
        log_connection: 日志数据库连接
    """
    try:
        if 'homesites' not in data or not data['homesites']:
            print("没有房源数据，跳过价格历史更新")
            return
            
        log_cursor = log_connection.cursor(buffered=True)
        current_time = datetime.now()
        
        # 复用传入的主库连接
        main_cursor = main_connection.cursor(buffered=True)
        
        for property_data in data['homesites']:
            try:
                # 获取房源基本信息
                property_uuid = None
                title = property_data.get('name') or (property_data.get('address', '') or '').strip()
                
                # 从主库查询房源UUID（通过title和community_uuid）
                main_cursor.execute(
                    "SELECT uuid FROM property WHERE title = %s AND community_uuid = %s",
                    (title, community_uuid)
                )
                property_row = main_cursor.fetchone()
                if property_row:
                    property_uuid = property_row[0]
                
                if not property_uuid:
                    print(f"未找到房源UUID: {title}")
                    continue
                
                # 从主库获取已入库的房源信息（完全使用入库后的状态，而不是原始JSON状态）
                main_cursor.execute(
                    """SELECT bedrooms, bathrooms, size, status, listing_price, title 
                       FROM property WHERE uuid = %s""",
                    (property_uuid,)
                )
                property_info = main_cursor.fetchone()
                
                if not property_info:
                    print(f"未找到房源详细信息: {title}")
                    continue
                
                bedrooms, bathrooms, size, status, listing_price, property_title = property_info
                
                # 使用入库后的价格
                current_price = None
                if listing_price is not None:
                    current_price = int(listing_price)
                
                if current_price is None:
                    print(f"房源价格无效，跳过: {title}")
                    continue
                
                # 查询现有记录
                log_cursor.execute(
                    """SELECT lowest_price, lowest_price_time, highest_price, highest_price_time 
                       FROM property WHERE property_uuid = %s""",
                    (property_uuid,)
                )
                existing_record = log_cursor.fetchone()
                
                if existing_record:
                    # 更新现有记录
                    existing_lowest, existing_lowest_time, existing_highest, existing_highest_time = existing_record
                    
                    # 比较价格，确定是否需要更新最高/最低价
                    new_lowest_price = existing_lowest
                    new_lowest_time = existing_lowest_time
                    new_highest_price = existing_highest
                    new_highest_time = existing_highest_time
                    
                    # 检查最低价
                    if existing_lowest is None or current_price < existing_lowest:
                        new_lowest_price = current_price
                        new_lowest_time = current_time
                        print(f"更新最低价: {title} ${existing_lowest} -> ${current_price}")
                    
                    # 检查最高价
                    if existing_highest is None or current_price > existing_highest:
                        new_highest_price = current_price
                        new_highest_time = current_time
                        print(f"更新最高价: {title} ${existing_highest} -> ${current_price}")
                    
                    # 更新记录
                    log_cursor.execute(
                        """UPDATE property 
                           SET price = %s, bedrooms = %s, bathrooms = %s, size = %s, status = %s,
                               title = %s, lowest_price = %s, lowest_price_time = %s,
                               highest_price = %s, highest_price_time = %s,
                               update_time = %s
                           WHERE property_uuid = %s""",
                        (current_price, bedrooms, bathrooms, size, status, property_title,
                         new_lowest_price, new_lowest_time,
                         new_highest_price, new_highest_time,
                         current_time, property_uuid)
                    )
                else:
                    # 插入新记录
                    log_cursor.execute(
                        """INSERT INTO property 
                           (property_uuid, community_id, bedrooms, bathrooms, size, price,
                            title, lowest_price, lowest_price_time, highest_price, highest_price_time,
                            status, created_time, update_time)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (property_uuid, community_cache_id, bedrooms, bathrooms, size, current_price,
                         property_title, current_price, current_time, current_price, current_time,
                         status, current_time, current_time)
                    )
                    print(f"新增房源价格记录: {title} ${current_price}")
                    
            except Exception as e:
                print(f"处理房源价格历史失败: {property_data.get('address', 'Unknown')} - {str(e)}")
                continue
        
        log_connection.commit()
        log_cursor.close()
        main_cursor.close()  # 只关闭游标，不关闭连接（因为是复用的）
        print(f"房源价格历史更新完成，社区: {community_uuid}")
        
    except Exception as e:
        print(f"更新房源价格历史失败: {str(e)}")
        # 确保游标被关闭
        try:
            if 'main_cursor' in locals():
                main_cursor.close()
        except:
            pass

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python import_builder_communities.py <path/to/community.json>")
        sys.exit(1)
    
    try:
        with open(sys.argv[1], encoding='utf-8') as f:
            data = json.load(f)
        
        importer = CommunityImporter()
        
        # 处理社区
        community_uuid = importer.process_community(data)
        # 处理户型，收集本次入库的户型UUID
        floorplan_name_to_uuid = {}
        floorplan_uuids = []  # 记录本次入库的户型UUID
        if 'homeplans' in data:
            for floorplan in data['homeplans']:
                try:
                    floorplan_uuid = importer.process_floorplan(floorplan, community_uuid)
                    floorplan_name_to_uuid[floorplan.get('name')] = floorplan_uuid
                    floorplan_uuids.append(floorplan_uuid)  # 收集UUID
                except Exception as e:
                    print(f"户型处理失败: {str(e)}")
        # 处理房源数据，收集本次入库的房源UUID
        processed_property_titles = []  # 记录JSON中处理过的房源title
        property_uuids = []  # 记录本次入库的房源UUID
        if 'homesites' in data:
            for property_data in data['homesites']:
                try:
                    # 通过名称等方式找到 floorplan_uuid
                    plan_names = [property_data.get('plan'), property_data.get('plan_name'), property_data.get('floorplan')]
                    plan_names = [p for p in plan_names if p]
                    floorplan_uuid = None
                    for pname in plan_names:
                        if pname in floorplan_name_to_uuid:
                            floorplan_uuid = floorplan_name_to_uuid[pname]
                            break
                    print(f"处理房源: {property_data.get('address')}, 关联的户型UUID: {floorplan_uuid}")
                    property_uuid = importer.process_property(property_data, community_uuid, floorplan_uuid)
                    property_uuids.append(property_uuid)  # 收集UUID
                    
                    # 记录处理过的房源title
                    title = property_data.get('name') or (property_data.get('address', '') or '').strip()
                    if title:
                        processed_property_titles.append(title)
                except Exception as e:
                    print(f"房源处理失败: {str(e)}")
        
        # 将数据库中存在但不在JSON中的非Sold状态房源标记为Sold
        try:
            # 查询该社区下所有非Sold状态的房源
            query_existing = """SELECT uuid, title, status FROM property 
                              WHERE community_uuid = %s AND status != 'Sold'"""
            existing_properties = importer.db.execute_query(query_existing, (community_uuid,))
            
            if existing_properties:
                sold_count = 0
                for prop_uuid, prop_title, prop_status in existing_properties:
                    # 如果房源不在JSON中，标记为Sold
                    if prop_title not in processed_property_titles:
                        update_sold_query = """UPDATE property SET status = 'Sold', updated_at = %s 
                                             WHERE uuid = %s"""
                        importer.db.execute_query(update_sold_query, (datetime.now(), prop_uuid), fetch_results=False)
                        sold_count += 1
                        print(f"房源已标记为Sold: {prop_title} (原状态: {prop_status})")
                
                if sold_count > 0:
                    print(f"共有 {sold_count} 个房源被标记为Sold（不在JSON中的非Sold房源）")
        except Exception as e:
            print(f"标记Sold状态失败: {str(e)}")

        # 归档本次入库的数据到日志数据库
        archive_main_connection = None
        archive_log_connection = None
        try:
            # 使用连接池创建数据库连接
            main_pool = DBConnector.get_main_pool()
            archive_main_connection = main_pool.get_connection()
            
            log_pool = DBConnector.get_log_pool()
            archive_log_connection = log_pool.get_connection()
            
            # 获取归档编号
            archive_no = get_and_update_archive_no(data, archive_log_connection, community_uuid)
            
            if archive_no:
                archive_data_to_log_db(community_uuid, floorplan_uuids, property_uuids, archive_no, archive_main_connection, archive_log_connection)
            else:
                print("警告: 未获取到归档编号，跳过归档")
            
        except Exception as archive_exc:
            print(f"归档数据失败: {archive_exc}")
        finally:
            # 确保连接被关闭
            if archive_main_connection and archive_main_connection.is_connected():
                try:
                    archive_main_connection.close()
                except:
                    pass
            if archive_log_connection and archive_log_connection.is_connected():
                try:
                    archive_log_connection.close()
                except:
                    pass

        print("数据导入完成！")
        
    except Exception as e:
        print(f"导入失败: {str(e)}")
        sys.exit(1)
    finally:
        # 确保数据库连接被正确关闭
        if 'importer' in locals() and importer:
            importer.close()

def archive_data_to_log_db(community_uuid, floorplan_uuids, property_uuids, archive_no, main_connection, log_connection):
    """
    将社区的所有数据归档到日志数据库（全量归档）
    
    注意：此函数会归档该社区在数据库中的所有户型和房源，而不仅仅是本次处理的数据
    这样可以确保每次归档都是完整的快照
    
    Args:
        community_uuid: 社区UUID
        floorplan_uuids: 本次入库的户型UUID列表（已废弃，改为查询数据库）
        property_uuids: 本次入库的房源UUID列表（已废弃，改为查询数据库）
        archive_no: 归档编号（从 community_cache 获取）
        main_connection: 主数据库连接
        log_connection: 日志数据库连接
    """
    try:
        archive_time = datetime.now()
        main_cursor = main_connection.cursor(buffered=True, dictionary=True)
        log_cursor = log_connection.cursor(buffered=True)
        
        print(f"归档编号: {archive_no}")
        print(f"注意: 将归档该社区的所有数据（全量归档），而不仅仅是本次处理的数据")
        
        # 从数据库查询该社区的所有户型UUID（全量）
        main_cursor.execute("SELECT uuid FROM floorplan WHERE community_uuid = %s", (community_uuid,))
        all_floorplan_uuids = [row['uuid'] for row in main_cursor.fetchall()]
        print(f"从数据库查询到 {len(all_floorplan_uuids)} 个户型（本次JSON处理了 {len(floorplan_uuids) if floorplan_uuids else 0} 个）")
        
        # 从数据库查询该社区的所有房源UUID（全量）
        main_cursor.execute("SELECT uuid FROM property WHERE community_uuid = %s", (community_uuid,))
        all_property_uuids = [row['uuid'] for row in main_cursor.fetchall()]
        print(f"从数据库查询到 {len(all_property_uuids)} 个房源（本次JSON处理了 {len(property_uuids) if property_uuids else 0} 个）")
        
        # 使用查询到的全量UUID列表进行归档
        floorplan_uuids = all_floorplan_uuids
        property_uuids = all_property_uuids
        
        # 1. 归档本次入库的社区数据到 community_archive
        print(f"开始归档社区数据: {community_uuid}")
        main_cursor.execute("SELECT * FROM community WHERE uuid = %s", (community_uuid,))
        community_data = main_cursor.fetchone()
        
        if community_data:
            # 构建插入语句，添加 archive_no 和 archive_time，排除主键id避免冲突
            columns = [col for col in community_data.keys() if col != 'id'] + ['archive_no', 'archive_time']
            values = [community_data[col] for col in community_data.keys() if col != 'id'] + [archive_no, archive_time]
            placeholders = ', '.join(['%s'] * len(values))
            columns_str = ', '.join([f"`{col}`" for col in columns])
            
            insert_query = f"INSERT INTO community_archive ({columns_str}) VALUES ({placeholders})"
            log_cursor.execute(insert_query, values)
            print(f"社区归档成功: {community_data.get('name')} (archive_no={archive_no})")
        
        # 2. 归档本次入库的户型数据到 floorplan_archive
        floorplan_count = 0
        if floorplan_uuids:
            print(f"开始归档户型数据...")
            for floorplan_uuid in floorplan_uuids:
                main_cursor.execute("SELECT * FROM floorplan WHERE uuid = %s", (floorplan_uuid,))
                floorplan_data = main_cursor.fetchone()
                
                if floorplan_data:
                    # 添加 archive_no 和 archive_time，排除主键id避免冲突
                    columns = [col for col in floorplan_data.keys() if col != 'id'] + ['archive_no', 'archive_time']
                    values = [floorplan_data[col] for col in floorplan_data.keys() if col != 'id'] + [archive_no, archive_time]
                    placeholders = ', '.join(['%s'] * len(values))
                    columns_str = ', '.join([f"`{col}`" for col in columns])
                    
                    insert_query = f"INSERT INTO floorplan_archive ({columns_str}) VALUES ({placeholders})"
                    log_cursor.execute(insert_query, values)
                    floorplan_count += 1
            
            print(f"户型归档成功: {floorplan_count} 个 (archive_no={archive_no})")
        
        # 3. 归档本次入库的房源数据到 property_archive
        property_count = 0
        if property_uuids:
            print(f"开始归档房源数据...")
            for property_uuid in property_uuids:
                main_cursor.execute("SELECT * FROM property WHERE uuid = %s", (property_uuid,))
                property_data = main_cursor.fetchone()
                
                if property_data:
                    # 添加 archive_no 和 archive_time，排除主键id避免冲突
                    columns = [col for col in property_data.keys() if col != 'id'] + ['archive_no', 'archive_time']
                    values = [property_data[col] for col in property_data.keys() if col != 'id'] + [archive_no, archive_time]
                    placeholders = ', '.join(['%s'] * len(values))
                    columns_str = ', '.join([f"`{col}`" for col in columns])
                    
                    insert_query = f"INSERT INTO property_archive ({columns_str}) VALUES ({placeholders})"
                    log_cursor.execute(insert_query, values)
                    property_count += 1
            
            print(f"房源归档成功: {property_count} 个 (archive_no={archive_no})")
        
        # 提交事务
        log_connection.commit()
        
        print(f"归档完成: 社区1个, 户型{floorplan_count}个, 房源{property_count}个")
        
        main_cursor.close()
        log_cursor.close()
        
    except Exception as e:
        print(f"归档数据失败: {str(e)}")
        import traceback
        traceback.print_exc()
