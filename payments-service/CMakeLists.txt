cmake_minimum_required(VERSION 3.16)
project(payments_service CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(PQXX REQUIRED libpqxx)
pkg_check_modules(RABBITMQ REQUIRED librabbitmq)

add_executable(payments_service src/main.cpp)
target_include_directories(payments_service PRIVATE
    /usr/include
    ${CMAKE_CURRENT_SOURCE_DIR}/../common
    ${PQXX_INCLUDE_DIRS}
    ${RABBITMQ_INCLUDE_DIRS}
)
target_link_libraries(payments_service PRIVATE
    Threads::Threads
    ${PQXX_LIBRARIES}
    ${RABBITMQ_LIBRARIES}
)

find_package(httplib CONFIG QUIET)
if(TARGET httplib::httplib)
  target_link_libraries(payments_service PRIVATE httplib::httplib)
else()
  pkg_check_modules(HTTPLIB QUIET cpp-httplib)
  if(HTTPLIB_FOUND)
    target_include_directories(payments_service PRIVATE ${HTTPLIB_INCLUDE_DIRS})
    target_link_libraries(payments_service PRIVATE ${HTTPLIB_LIBRARIES})
  else()
    target_link_libraries(payments_service PRIVATE cpp-httplib)
  endif()
endif()
