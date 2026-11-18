import asyncio
from elasticsearch import AsyncElasticsearch

async def delete_large_data_background():
    # 1. 비동기 클라이언트 연결 설정
    es = AsyncElasticsearch(
        "https://localhost:9200",
        basic_auth=("elastic", "your_password"),
        verify_certs=False
    )

    index_name = "your_large_index"
    delete_query = {
        "query": {
            "range": {
                "created_at": {"lt": "now-30d"}  # 30일 이전 데이터 삭제 예시
            }
        }
    }

    try:
        # 2. wait_for_completion=False 설정하여 즉시 Task ID만 반환받음
        print("🚀 백그라운드 삭제 작업을 요청합니다...")
        response = await es.delete_by_query(
            index=index_name,
            body=delete_query,
            conflicts="proceed",
            slices="auto",
            wait_for_completion=False  # 핵심 옵션
        )
        
        task_id = response["task"]
        print(f"✅ 백그라운드 작업 시작됨! Task ID: {task_id}")
        print("🔎 완료될 때까지 상태를 모니터링합니다...\n")

        # 3. 폴링(Polling) 루프를 돌며 작업 완료 여부 확인
        while True:
            task_status = await es.tasks.get(task_id=task_id)
            
            # 작업이 완료되었는지 확인
            if task_status.get("completed"):
                print("\n🎉 삭제 작업이 최종 완료되었습니다!")
                
                # 결과 요약 출력
                task_response = task_status["response"]
                print(f"📄 총 검색된 문서: {task_response['total']}")
                print(f"🗑️ 실제 삭제된 문서: {task_response['deleted']}")
                print(f"⚠️ 버전 충돌 횟수: {task_response['version_conflicts']}")
                break
                
            else:
                # 아직 진행 중인 경우 상태 및 진행도 출력
                status_details = task_status["task"]["status"]
                total_docs = status_details.get("total", 0)
                deleted_docs = status_details.get("deleted", 0)
                
                print(f"⏳ 진행 중... (삭제된 문서: {deleted_docs} / 전체 예정: {total_docs})")
                
                # 5초 간격으로 확인
                await asyncio.sleep(5)

    except Exception as e:
        print(f"❌ 에러 발생: {e}")
        
    finally:
        # 4. 클라이언트 세션 정리
        await es.close()

if __name__ == "__main__":
    asyncio.run(delete_large_data_background())