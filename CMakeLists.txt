cmake_minimum_required(VERSION 3.30)
find_package(Qt6 REQUIRED COMPONENTS Core)

add_executable(qt_strand_test main.cpp QStrand.cpp)
target_link_libraries(qt_strand_test PRIVATE Qt6::Core)
set_target_properties(qt_strand_test PROPERTIES WIN32_EXECUTABLE FALSE)

if(MSVC)
    target_compile_options(qt_strand_test PRIVATE /utf-8)
endif()
