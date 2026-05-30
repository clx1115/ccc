from flask import Flask, jsonify, Response
from flask_cors import CORS
import subprocess
import psutil
import os
import sys
import logging
import json
import threading
import queue
from datetime import datetime, timedelta

app = Flask(__name__)
# 添加跨域支持
CORS(app, origins="*", allow_headers=["Content-Type", "Authorization"], 
     methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"])

# 配置Flask返回中文不转义
app.config['JSON_AS_ASCII'] = False

# 配置日志
from datetime import datetime

# 创建logs目录
os.makedirs('logs', exist_ok=True)

# 生成日志文件名（按日期）
log_filename = f"logs/api_{datetime.now().strftime('%Y%m%d')}.log"

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_filename, encoding='utf-8')
    ]
)
logger = logging.getLogger(__name__)

# 存储运行中的进程信息和日志
from typing import Dict, Any, Optional
import subprocess

running_process: Dict[str, Any] = {
    'pid': None,  # int | None
    'start_time': None,  # str | None
    'status': 'idle',  # str
    'process': None  # subprocess.Popen | None
}

# 存储日志的队列（最多保存1000行）
log_queue = []
MAX_LOG_LINES = 1000


def read_process_output(pipe, log_type):
    """读取进程输出并存储到日志队列"""
    try:
        for line in iter(pipe.readline, b''):
            if line:
                try:
                    decoded_line = line.decode('utf-8', errors='ignore').strip()
                    if decoded_line:
                        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                        log_entry = f"[{timestamp}] {decoded_line}"
                        log_queue.append(log_entry)
                        # 保持队列大小
                        if len(log_queue) > MAX_LOG_LINES:
                            log_queue.pop(0)
                except Exception as e:
                    pass
    except Exception as e:
        logger.error(f"读取{log_type}输出时出错: {str(e)}")
    finally:
        pipe.close()


def is_main_running():
    """检查main.py是否正在运行"""
    if running_process['pid'] is None:
        return False
    
    try:
        # 检查进程是否存在
        pid = running_process['pid']
        if pid is None:
            return False
        
        process = psutil.Process(pid)
        # 检查进程是否是Python进程且命令行包含main.py
        cmdline = ' '.join(process.cmdline())
        if 'main.py' in cmdline and process.is_running():
            return True
        else:
            # 进程已结束，清理状态并记录日志
            logger.info(f"检测到main.py进程(PID: {pid})已结束，清理状态")
            cleanup_process_state()
            return False
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        # 进程不存在或无法访问，清理状态
        pid = running_process['pid']
        logger.info(f"main.py进程(PID: {pid})不存在或无法访问，清理状态")
        cleanup_process_state()
        return False


def cleanup_process_state():
    """清理进程状态"""
    old_pid = running_process['pid']
    running_process['pid'] = None
    running_process['start_time'] = None
    running_process['status'] = 'idle'
    running_process['process'] = None
    
    # 添加完成日志
    if old_pid:
        log_entry = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] main.py进程(PID: {old_pid})已完成，所有资源已清理"
        log_queue.append(log_entry)
        if len(log_queue) > MAX_LOG_LINES:
            log_queue.pop(0)
        logger.info(f"main.py进程(PID: {old_pid})已完成，状态已清理")


@app.route('/api/start', methods=['GET', 'POST'])
def start_scraping():
    """启动爬虫任务"""
    try:
        # 检查是否已经在运行
        if is_main_running():
            start_time_str = running_process['start_time']
            if start_time_str:
                running_duration = str(datetime.now() - datetime.fromisoformat(start_time_str))
            else:
                running_duration = "未知"
            
            result = {
                'status': 'warning',
                'message': '任务已在运行中，请勿重复启动',
                'pid': running_process['pid'],
                'start_time': start_time_str,
                'running_duration': running_duration
            }
            return Response(
                json.dumps(result, ensure_ascii=False, indent=2),
                mimetype='application/json; charset=utf-8'
            ), 200
        
        # 启动main.py
        logger.info("正在启动main.py...")
        
        # 清空日志队列
        log_queue.clear()
        
        # 使用subprocess.Popen在后台运行
        process = subprocess.Popen(
            [sys.executable, 'main.py'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.getcwd(),
            bufsize=1,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == 'win32' else 0
        )
        
        # 启动线程读取输出（设置为守护线程，主程序退出时自动清理）
        stdout_thread = threading.Thread(
            target=read_process_output, 
            args=(process.stdout, 'stdout'),
            name=f"stdout-reader-{process.pid}"
        )
        stderr_thread = threading.Thread(
            target=read_process_output, 
            args=(process.stderr, 'stderr'),
            name=f"stderr-reader-{process.pid}"
        )
        stdout_thread.daemon = True
        stderr_thread.daemon = True
        stdout_thread.start()
        stderr_thread.start()
        
        # 更新运行状态
        running_process['pid'] = int(process.pid)
        running_process['start_time'] = datetime.now().isoformat()
        running_process['status'] = 'running'
        running_process['process'] = process
        
        logger.info(f"main.py已启动，PID: {process.pid}")
        
        result = {
            'status': 'success',
            'message': '爬虫任务已成功启动',
            'pid': int(process.pid),
            'start_time': running_process['start_time']
        }
        return Response(
            json.dumps(result, ensure_ascii=False, indent=2),
            mimetype='application/json; charset=utf-8'
        ), 200
        
    except Exception as e:
        logger.error(f"启动任务时出错: {str(e)}")
        result = {
            'status': 'error',
            'message': f'启动失败: {str(e)}'
        }
        return Response(
            json.dumps(result, ensure_ascii=False, indent=2),
            mimetype='application/json; charset=utf-8'
        ), 500


@app.route('/api/status', methods=['GET'])
def get_status():
    """获取任务运行状态"""
    try:
        is_running = is_main_running()
        
        if is_running:
            start_time_str = running_process['start_time']
            if start_time_str is None:
                # 如果开始时间为空，使用当前时间
                start_time = datetime.now()
                duration = timedelta(0)
            else:
                start_time = datetime.fromisoformat(start_time_str)
                duration = datetime.now() - start_time
            
            result = {
                'status': 'running',
                'message': '任务正在运行中',
                'pid': running_process['pid'],
                'start_time': start_time_str,
                'running_duration': str(duration)
            }
            return Response(
                json.dumps(result, ensure_ascii=False, indent=2),
                mimetype='application/json; charset=utf-8'
            ), 200
        else:
            # 检查是否有最近完成的任务日志
            recent_completion = any("已完成，所有资源已清理" in log for log in log_queue[-10:])
            
            if recent_completion:
                result = {
                    'status': 'completed',
                    'message': '任务已完成，所有资源已清理，可以重新启动'
                }
            else:
                result = {
                    'status': 'idle',
                    'message': '当前没有任务在运行'
                }
            
            return Response(
                json.dumps(result, ensure_ascii=False, indent=2),
                mimetype='application/json; charset=utf-8'
            ), 200
            
    except Exception as e:
        logger.error(f"获取状态时出错: {str(e)}")
        result = {
            'status': 'error',
            'message': f'获取状态失败: {str(e)}'
        }
        return Response(
            json.dumps(result, ensure_ascii=False, indent=2),
            mimetype='application/json; charset=utf-8'
        ), 500


@app.route('/api/stop', methods=['POST', 'GET'])
def stop_scraping():
    """停止爬虫任务"""
    try:
        if not is_main_running():
            result = {
                'status': 'warning',
                'message': '⚠️ 当前没有任务在运行'
            }
            return Response(
                json.dumps(result, ensure_ascii=False, indent=2),
                mimetype='application/json; charset=utf-8'
            ), 200
        
        # 终止进程
        process = None
        try:
            pid = running_process['pid']
            if pid is None:
                result = {
                    'status': 'error',
                    'message': '❌ 无效的进程ID'
                }
                return Response(
                    json.dumps(result, ensure_ascii=False, indent=2),
                    mimetype='application/json; charset=utf-8'
                ), 400
            
            process = psutil.Process(pid)
            process.terminate()
            process.wait(timeout=10)
            
            logger.info(f"任务已停止，PID: {running_process['pid']}")
            
            # 清理状态
            old_pid = running_process['pid']
            cleanup_process_state()
            
            # 添加停止日志
            log_entry = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] 任务已被手动停止，PID: {old_pid}"
            log_queue.append(log_entry)
            if len(log_queue) > MAX_LOG_LINES:
                log_queue.pop(0)
            
            result = {
                'status': 'success',
                'message': '✅ 任务已成功停止',
                'stopped_pid': old_pid
            }
            return Response(
                json.dumps(result, ensure_ascii=False, indent=2),
                mimetype='application/json; charset=utf-8'
            ), 200
            
        except psutil.TimeoutExpired:
            # 如果进程没有响应，强制杀死
            try:
                if process is not None:
                    process.kill()
                    logger.warning(f"强制终止任务，PID: {running_process['pid']}")
                else:
                    logger.error("无法强制终止进程：进程对象未初始化")
            except Exception as kill_error:
                logger.error(f"强制终止进程时出错: {kill_error}")
            
            old_pid = running_process['pid']
            cleanup_process_state()
            
            # 添加强制停止日志
            log_entry = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] 任务已被强制停止，PID: {old_pid}"
            log_queue.append(log_entry)
            if len(log_queue) > MAX_LOG_LINES:
                log_queue.pop(0)
            
            result = {
                'status': 'success',
                'message': '⚠️ 任务已被强制停止',
                'stopped_pid': old_pid
            }
            return Response(
                json.dumps(result, ensure_ascii=False, indent=2),
                mimetype='application/json; charset=utf-8'
            ), 200
            
    except Exception as e:
        logger.error(f"停止任务时出错: {str(e)}")
        result = {
            'status': 'error',
            'message': f'❌ 停止失败: {str(e)}'
        }
        return Response(
            json.dumps(result, ensure_ascii=False, indent=2),
            mimetype='application/json; charset=utf-8'
        ), 500


@app.route('/api/health', methods=['GET'])
def health_check():
    """健康检查接口"""
    result = {
        'status': 'healthy',
        'message': '✅ API服务运行正常',
        'timestamp': datetime.now().isoformat()
    }
    return Response(
        json.dumps(result, ensure_ascii=False, indent=2),
        mimetype='application/json; charset=utf-8'
    ), 200


@app.route('/api/logs', methods=['GET'])
def get_logs():
    """获取采集日志"""
    try:
        result = {
            'status': 'success',
            'logs': log_queue[-100:] if len(log_queue) > 100 else log_queue,  # 返回最近100条
            'total_lines': len(log_queue),
            'is_running': is_main_running()
        }
        return Response(
            json.dumps(result, ensure_ascii=False, indent=2),
            mimetype='application/json; charset=utf-8'
        ), 200
    except Exception as e:
        logger.error(f"获取日志时出错: {str(e)}")
        result = {
            'status': 'error',
            'message': f'❌ 获取日志失败: {str(e)}'
        }
        return Response(
            json.dumps(result, ensure_ascii=False, indent=2),
            mimetype='application/json; charset=utf-8'
        ), 500


@app.route('/', methods=['GET'])
def index():
    """首页 - 显示采集日志"""
    html = """
    <!DOCTYPE html>
    <html>
    <head>
        <meta charset="UTF-8">
        <title>采集日志</title>
        <style>
            * { margin: 0; padding: 0; box-sizing: border-box; }
            body { 
                font-family: 'Consolas', 'Monaco', monospace; 
                background: #1e1e1e; 
                color: #d4d4d4;
                height: 100vh;
                overflow: hidden;
            }
            #log-container {
                height: 100vh;
                overflow-y: auto;
                padding: 10px;
                font-size: 13px;
                line-height: 1.5;
            }
            .log-line {
                padding: 2px 0;
                white-space: pre-wrap;
                word-wrap: break-word;
            }
            .no-logs {
                color: #888;
                text-align: center;
                padding: 20px;
            }
            #log-container::-webkit-scrollbar {
                width: 10px;
            }
            #log-container::-webkit-scrollbar-track {
                background: #2d2d2d;
            }
            #log-container::-webkit-scrollbar-thumb {
                background: #555;
                border-radius: 5px;
            }
            #log-container::-webkit-scrollbar-thumb:hover {
                background: #666;
            }
        </style>
    </head>
    <body>
        <div id="log-container">
            <div class="no-logs">等待日志...</div>
        </div>
        
        <script>
            let lastLogHash = '';
            
            function fetchLogs() {
                fetch('/api/logs')
                    .then(response => response.json())
                    .then(data => {
                        if (data.status === 'success' && data.logs && data.logs.length > 0) {
                            const container = document.getElementById('log-container');
                            const shouldScroll = container.scrollHeight - container.scrollTop <= container.clientHeight + 50;
                            
                            // 使用最后一条日志作为标识，检查是否有新内容
                            const currentHash = data.logs[data.logs.length - 1];
                            
                            if (currentHash !== lastLogHash) {
                                container.innerHTML = data.logs.map(log => 
                                    `<div class="log-line">${escapeHtml(log)}</div>`
                                ).join('');
                                lastLogHash = currentHash;
                                
                                if (shouldScroll) {
                                    container.scrollTop = container.scrollHeight;
                                }
                            }
                        }
                    })
                    .catch(error => {
                        console.error('获取日志失败:', error);
                    });
            }
            
            function escapeHtml(text) {
                const div = document.createElement('div');
                div.textContent = text;
                return div.innerHTML;
            }
            
            // 每3秒更新一次日志（更频繁）
            setInterval(fetchLogs, 3000);
            
            // 立即获取一次
            fetchLogs();
        </script>
    </body>
    </html>
    """
    return html


if __name__ == '__main__':
    logger.info("启动API服务器，端口: 7000")
    
    # 使用 waitress 作为生产服务器（跨平台兼容）
    try:
        from waitress import serve
        logger.info("使用 Waitress 服务器启动")
        serve(app, host='0.0.0.0', port=7000, threads=4, channel_timeout=120)
    except ImportError:
        logger.warning("Waitress 未安装，使用 Flask 开发服务器（不推荐用于生产环境）")
        logger.warning("请运行: pip install waitress")
        app.run(host='0.0.0.0', port=7000, debug=False, threaded=True)
