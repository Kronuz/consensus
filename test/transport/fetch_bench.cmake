# Adds consensus_fetch_bench (fetch_bench.cc) to a build without touching CMakeLists.txt:
#   cmake -S . -B build -DCONSENSUS_TRANSPORT=ON -DCMAKE_PROJECT_consensus_INCLUDE=$PWD/test/transport/fetch_bench.cmake
# CONSENSUS_FETCH_BENCH names another copy of the source, to build it against another checkout.
cmake_minimum_required(VERSION 3.19)
function(consensus_fetch_bench_add)
	set(source "${CONSENSUS_FETCH_BENCH}")
	if(NOT source)
		set(source "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/fetch_bench.cc")
	endif()
	add_executable(consensus_fetch_bench "${source}")
	target_include_directories(consensus_fetch_bench PRIVATE "${CMAKE_SOURCE_DIR}/test/transport")
	target_link_libraries(consensus_fetch_bench PRIVATE consensus::transport)
endfunction()
cmake_language(DEFER DIRECTORY "${CMAKE_SOURCE_DIR}" CALL consensus_fetch_bench_add)
