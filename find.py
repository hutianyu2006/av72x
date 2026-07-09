import asyncio
import random
import logging
from bilibili_api import video
# 额外导入 NetworkException
from bilibili_api.exceptions import ResponseCodeException, NetworkException

# ================= 增加日志配置 =================
# 配置一个专门用于记录搜索最终结果的 logger
search_logger = logging.getLogger("SearchResult")
search_logger.setLevel(logging.INFO)
# 设置写入到 search.log 中，模式为追加 (a)，指定 utf-8 编码
file_handler = logging.FileHandler("search.log", mode="a", encoding="utf-8")
# 定义日志格式：时间 - 消息
formatter = logging.Formatter('%(asctime)s - %(message)s')
file_handler.setFormatter(formatter)
search_logger.addHandler(file_handler)
# ===============================================

async def worker(worker_id, queue):
    while True:
        aid = await queue.get()
        if aid is None:
            break
            
        retry_count = 0  # 记录当前视频的重试次数
        
        while True:
            try:
                v = video.Video(aid=aid)
                info = await v.get_info()
                
                title = info.get('title')
                print(f"🎉 [发现存在] AV{aid} 存在！标题: {title}")
                
                # 记录存在的视频到单独文件
                with open("exist_videos.txt", "a", encoding="utf-8") as f:
                    f.write(f"AV{aid} - {title}\n")
                    
                # 日志写入最终结果：存在
                search_logger.info(f"AV{aid} : 存在 - {title}")
                    
                await asyncio.sleep(1 + random.uniform(-0.5, 0.5))
                break  
                
            except ResponseCodeException as e:
                if e.code == -404:
                    # 日志写入最终结果：不存在
                    search_logger.info(f"AV{aid} : 不存在 (-404)")
                    await asyncio.sleep(1 + random.uniform(-0.5, 0.5))
                    break  
                elif e.code == -412:
                    retry_count += 1
                    wait_time = min(60, retry_count * 10)
                    print(f"[应用层风控] Worker-{worker_id} AV{aid} 被拦截(-412)，暂停 {wait_time} 秒...")
                    await asyncio.sleep(wait_time + random.uniform(0, 2))
                else:
                    print(f"[状态码异常] AV{aid} 返回 {e.code}，正在抖动重试...")
                    await asyncio.sleep(1 + random.uniform(-0.5, 0.5))
                    
            except NetworkException as e:
                # 捕获底层网络流控/阻断异常
                retry_count += 1
                # 惩罚性休眠：网络阻断通常比 412 更严重，多等一会儿，上限 120 秒
                wait_time = min(120, retry_count * 15)
                print(f"🚧 [网络层流控] Worker-{worker_id} AV{aid} 触发 NetworkException (遭切断)，暂停 {wait_time} 秒让 IP 喘息...")
                await asyncio.sleep(wait_time + random.uniform(0, 2))
                
            except Exception as e:
                print(f"❌ [未知异常] AV{aid} 报错: {type(e).__name__} - {e}")
                
                if type(e).__name__ == "ArgsException":
                    print("🚨 发生底层参数/依赖错误，程序退出。")
                    # 【日志】写入最终结果：参数异常导致退出
                    search_logger.info(f"AV{aid} : 失败终止 (ArgsException)")
                    break
                    
                await asyncio.sleep(1 + random.uniform(-0.5, 0.5))
                
        queue.task_done()

async def main():
    start_aid = 72051701
    end_aid = 72999951
    total_count = end_aid - start_aid + 1
    
    queue = asyncio.Queue(maxsize=200)
    
    # 20 个 worker
    workers = []
    worker_num = 20 
    for i in range(worker_num):
        task = asyncio.create_task(worker(i, queue))
        workers.append(task)
        
    print(f"🚀 开始扫描！QPS 目标: {worker_num}。遇风控或断流将自动执行指数退避。")
    print("📝 所有 AV 号扫描的最终结果将会同步保存在 search.log 中")
    
    for aid in range(start_aid, end_aid + 1):
        await queue.put(aid)
        
        if (aid - start_aid) % 10000 == 0 and aid != start_aid:
            progress = (aid - start_aid) / total_count * 100
            print(f"📊 进度: 查到了 AV{aid}，进度: {progress:.2f}%")
            
    await queue.join()
    for _ in range(worker_num):
        await queue.put(None)
    await asyncio.gather(*workers)
    print("✅ 检查完毕！")

if __name__ == "__main__":
    asyncio.run(main())
