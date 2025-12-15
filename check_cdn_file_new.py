#!/bin/bash
# -*- coding:utf-8 -*-
import cmd
import os
import re
import sys
import glob
import datetime
import hashlib
import datetime
import time
import subprocess
from mysql_util import mysql_sql


cdn_record_table = 't_load_cdn_log_record'


def is_gz_file(file_name):
        with open(file_name, 'rb') as f:
            if f.read(2) != b'\x1f\x8b':
                print (file_name+" is not a gz file")
                return False
            else:
                return True
# def get_select_sql(file_name):
#     sql = 'select file_name,status from %s where file_name = "%s"' % (cdn_record_table,file_name)
#     return sql

def get_insert_sql(file_name,arrive_nas_time,status):
    sql = 'insert into %s (file_name,arrive_nas_time,status) values ("%s","%s","%s")' % (cdn_record_table,file_name,arrive_nas_time,status)
    return sql



# def is_already_load(gz_file_name):
#     file_base_name = os.path.basename(gz_file_name)
#     select_sql = get_select_sql(file_base_name)
#     results = mysql_sql(select_sql,True,True)
#     if results and results[1] == '1':
#         print("File "+gz_file_name+" already load to hive")
#         return True
#     elif results and results[1] != '1':
#         return False
#     insert_sql = get_insert_sql(file_base_name,'0')
#     mysql_sql(insert_sql)
#     return False

def calculate_md5(file_path):
    """计算文件的MD5值"""
    md5_hash = hashlib.md5()
    with open(file_path, "rb") as f:
        # 以块方式读取文件，避免大文件内存问题
        for chunk in iter(lambda: f.read(4096), b""):
            md5_hash.update(chunk)
    return md5_hash.hexdigest()

def get_expected_md5(checksum_file):
    """从校验文件中提取MD5值"""
    with open(checksum_file, "r") as f:
        line = f.readline().strip()
        parts = line.split()
        if len(parts) == 1:
            return parts[0]

def set_hdfs_path(hdfs_source_path,cdn_id,day,hour):
  
    hdfs_path = os.path.join(hdfs_source_path,cdn_id,day,hour)
    cmd = "hdfs dfs -mkdir -p %s" % (hdfs_path)
    process = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        exit(1)
    print("Successfully create HDFS path %s" % (hdfs_path))
    hdfs_ls_cmd = "hdfs dfs -ls %s" % (hdfs_path)
    process = subprocess.Popen(hdfs_ls_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        exit(1)
    if stdout.decode().strip():
        rm_hdfs_cmd = "hdfs dfs -rm -f %s/*" % (hdfs_path)
        process = subprocess.Popen(rm_hdfs_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        stdout, stderr = process.communicate()
        if process.returncode != 0:
            print("Error executing command%s:" % stderr.decode().strip())
            exit(1)
    return hdfs_path



def get_need_to_hive_file_list(file_path,check_time_flag_start,check_time_flag):
    file_list = []
    for f in os.listdir(file_path):
        if str(f).endswith('txt'):
            # select_sql = get_select_sql(f,'1')
            # results = mysql_sql(select_sql,True)
            # if results[0] > 0:
            #     continue
            f_path = os.path.join(file_path,f)
            mtime = os.path.getmtime(f_path)
            mtime_dt = datetime.datetime.fromtimestamp(mtime)
            if mtime_dt >= check_time_flag_start and mtime_dt < check_time_flag:
                # insert_sql = get_insert_sql(f,'0')
                # mysql_sql(insert_sql)
                file_list.append(f_path)
    return file_list

def get_file_mtime(file_path):
    mtime = os.path.getmtime(file_path)
    mtime_dt = datetime.datetime.fromtimestamp(mtime)
    return mtime_dt

def get_file_rows(file_path):
    command = 'zcat %s | wc -l' % (file_path)
    process = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        return -1
    return int(stdout.decode().strip())
def get_hdfs_file_rows(hdfs_file_path):
    command = 'hdfs dfs -cat %s | wc -l' % (hdfs_file_path)
    process = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        return -1
    return int(stdout.decode().strip())

def get_hdfs_file_size(hdfs_file_path):
    command = 'hdfs dfs -du %s' % (hdfs_file_path)
    process = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        return -1
    hdfs_du_output = stdout.decode().strip()
    return int(hdfs_du_output.split()[0])

def excute_put(hdfs_put_cmd):
    print (hdfs_put_cmd)
    process = subprocess.Popen(hdfs_put_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        return False
    return True

def excute_ls(ls_cmd):
    print (ls_cmd)
    process = subprocess.Popen(ls_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        return False
    print (stdout.decode().strip())
    return True


def check_hdfs_file_path(hdfs_ls_cmd):
    print (hdfs_ls_cmd)
    process = subprocess.Popen(hdfs_ls_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    if process.returncode != 0:
        print("Error executing command%s:" % stderr.decode().strip())
        return False
    print (stdout.decode().strip())
    return True


def check_hdfs_table_file_path(hdfs_table_file_path):
    """
    检查 HDFS 路径内容并区分错误类型：
      返回 (status, info)
      status:
        'not_exist'    - 路径不存在（FileNotFound）
        'cmd_error'    - 命令执行失败（其他错误）
        'empty'        - 路径存在但没有列出任何数据
        'has_data'     - 路径存在并且有数据（info 返回 stdout）
    """
    hdfs_ls_cmd = 'hdfs dfs -ls ' + hdfs_table_file_path
    print(hdfs_ls_cmd)
    process = subprocess.Popen(hdfs_ls_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    out_text = stdout.decode().strip()
    err_text = stderr.decode().strip()

    if process.returncode != 0:
        # 常见 HDFS 找不到路径的错误包含关键字：No such file or directory / FileNotFoundException / does not exist
        if ('No such file or directory' in err_text) or ('FileNotFoundException' in err_text) or ('does not exist' in err_text):
            print("HDFS path not found: %s" % hdfs_table_file_path)
            # err_text 可用于日志记录
            return 'not_exist', err_text
        else:
            # 其他命令/环境错误（权限、namenode unreachable 等）
            print("Error executing hdfs ls: %s" % err_text)
            return 'cmd_error', err_text

    # returncode == 0
    if not out_text:
        # 命令成功但没有输出，说明路径存在但没有匹配到文件
        print("HDFS path exists but no data: %s" % hdfs_table_file_path)
        return 'empty', ''
    else:
        # 有输出：返回列出的内容
        print("HDFS ls output:\n%s" % out_text)
        return 'has_data', out_text




def upload_to_hive(load_txt_file_dict):
    load_error_file_list = []
    skip_file_list = []
    for txt_file_path in load_txt_file_dict.keys():
        if txt_file_path in skip_file_list:
            continue
        table_name = "mgwh_rd_ods.video_cdn_third_party_d"
        depend_path='/data/nas/tmp/cdn_depend_flag'
        hdfs_source_path = "/data/mgwh/directcollect/file/temp/cdn_load/"
        hdfs_table_path = "hdfs://mm/data/mgwh/rd/hive/mgwh_rd_ods/video_cdn_third_party_d"
        datatime = os.path.basename(txt_file_path).split('_')[3]
        dayid= datatime[0:8]
        hourid = datatime[8:10]
        cdn_id = os.path.basename(txt_file_path).split('_')[2]
        gz_file_path = load_txt_file_dict[txt_file_path]
        gz_file_mtime = get_file_mtime(gz_file_path)
        datatime_dt = datetime.datetime.strptime(datatime, "%Y%m%d%H%M")
        time_diff = abs((gz_file_mtime - datatime_dt).total_seconds())
        if time_diff > (3600*12):
            data_arrive_nas = 0
        else:
            data_arrive_nas = 1
        hdfs_path = set_hdfs_path(hdfs_source_path,cdn_id,dayid,hourid)
        # same_datatime_list = [f for f in load_txt_file_dict.keys() if (os.path.basename(f).split('_')[2] == cdn_id and os.path.basename(f).split('_')[3] == datatime)]
        # hdfs_put_cmd = 'hdfs dfs -put '
        # hdfs_path = set_hdfs_path(hdfs_source_path,cdn_id,dayid,hourid)
        # for file_path in same_datatime_list:
        #     hdfs_put_cmd += load_txt_file_dict[file_path] + ' '
        # hdfs_put_cmd += hdfs_path
        gz_file_name_rows = get_file_rows(gz_file_path)
        gz_file_size = os.path.getsize(gz_file_path)
        hdfs_put_cmd = 'hdfs dfs -put ' + gz_file_path + ' ' + hdfs_path
        if not excute_put(hdfs_put_cmd):
            load_error_file_list.append(txt_file_path)
            continue
        hdfs_gz_file_size = get_hdfs_file_size(os.path.join(hdfs_path,os.path.basename(gz_file_path)))
        ####判断hdfs和本地文件大小是否相等，不相等则重试上传一次
        if gz_file_size != hdfs_gz_file_size:
            print("Error uploading %s to HDFS, local file size %s not match hdfs file size %s" % (gz_file_path,gz_file_size,hdfs_gz_file_size))
            hdfs_path = set_hdfs_path(hdfs_source_path,cdn_id,dayid,hourid)
            if not excute_put(hdfs_put_cmd):
                load_error_file_list.append(txt_file_path)
                continue
            hdfs_gz_file_size = get_hdfs_file_size(os.path.join(hdfs_path,os.path.basename(gz_file_path)))
            if gz_file_size != hdfs_gz_file_size:
                print("Error uploading %s to HDFS again, local file size %s not match hdfs file size %s" % (gz_file_path,gz_file_size,hdfs_gz_file_size))
                
            else:
                print("Successfully upload %s to HDFS and file_size are equal after retry" % (gz_file_path))
                continue

            load_error_file_list.append(txt_file_path)
            continue

        else:
            print("Successfully upload %s to HDFS and file_size are equal" % (gz_file_path))
        # hdfs_file_rows = get_hdfs_file_rows(os.path.join(hdfs_path,os.path.basename(gz_file_path)))
        # if gz_file_name_rows != hdfs_file_rows:
        #     print("Error uploading %s to HDFS, local file rows %s not match hdfs file rows %s" % (gz_file_path,gz_file_name_rows,hdfs_file_rows))
        #     load_error_file_list.append(txt_file_path)
        #     continue
        # hdfs_ls_cmd = 'hdfs dfs -ls ' + hdfs_path
        # check_hdfs_file_path(hdfs_ls_cmd)
        

        #hdfs_table_file_path=hdfs_table_path+'/dayid='+dayid+'/hourid='+hourid+'/cdn_id='+cdn_id+'/data_arrive_nas='+str(data_arrive_nas)+'/'+os.path.basename(gz_file_path)
        hdfs_table_file_path=hdfs_table_path+'/dayid='+dayid+'/hourid='+hourid+'/cdn_id='+cdn_id+'/data_arrive_nas=*/'+os.path.basename(gz_file_path)
        status, info = check_hdfs_table_file_path(hdfs_table_file_path)
        if status == 'not_exist':
            # 路径不存在，直接继续上传
            pass
        elif status == 'empty':
            # 路径存在但无数据，可直接上传或按需处理
            pass
        elif status == 'has_data':
            # 有历史数据，需要先删除再上传
            hdfs_rm_cmd = 'hdfs dfs -rm -f ' + hdfs_table_file_path
            print (hdfs_rm_cmd)
            process = subprocess.Popen(hdfs_rm_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            stdout, stderr = process.communicate()
            if process.returncode != 0:
                print("Error executing command%s:" % stderr.decode().strip())
                load_error_file_list.append(txt_file_path)
                continue
            print("Successfully remove existing HDFS file %s" % (hdfs_table_file_path))
        elif status == 'cmd_error':
            # 环境或权限错误，需要报警/退出
            load_error_file_list.append(txt_file_path)
            continue

        hive_cmd = "hive -e \"set hive.support.concurrency=true;" + "LOAD DATA INPATH '%s' INTO TABLE %s PARTITION(dayid='%s',hourid='%s',cdn_id='%s',data_arrive_nas='%s');\"" % (hdfs_path+"/MG_CDN_"+cdn_id+"_"+datatime+"*.log.gz",table_name,dayid,hourid,cdn_id,data_arrive_nas)
        load_process = subprocess.Popen(hive_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        stdout, stderr = load_process.communicate()
        print (hive_cmd)
        if load_process.returncode != 0:
            print ("Error uploading %s to Hive: %s" % (txt_file_path, stderr.decode()))
            load_error_file_list.append(txt_file_path)
        else:
            load_time = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            arrive_nas_time = gz_file_mtime.strftime('%Y-%m-%d %H:%M:%S')
            update_sql = 'update %s set status="1",file_rows=%s,load_time="%s",data_arrive_nas="%s" where file_name="%s" and arrive_nas_time="%s"' % (cdn_record_table,gz_file_name_rows,load_time,data_arrive_nas,os.path.basename(gz_file_path),arrive_nas_time)
            #print (update_sql)
            mysql_sql(update_sql)         
            #depend_file = os.path.join(depend_path, "MG_CDN_%s_%s.depend" % (cdn_id,datatime))
            #cmd_depend =  "touch %s" % (depend_file)
            #os.system(cmd_depend)
            #print("Successfully uploaded and create depend file %s success" % (depend_file))
        #skip_file_list = skip_file_list + same_datatime_list
    return load_error_file_list


def check_cdn_file(day_id,hour,file_path):
    path1= os.path.join(file_path,day_id)
    path2 = os.path.join(file_path,(datetime.datetime.strptime(day_id,"%Y%m%d") - datetime.timedelta(days=1)).strftime("%Y%m%d"))
    path3 = os.path.join(file_path,(datetime.datetime.strptime(day_id,"%Y%m%d") - datetime.timedelta(days=2)).strftime("%Y%m%d"))
    file_list = []
    # now_st = datetime.datetime.now().strftime("%Y%m%d%H%M")
    # check_time_flag = datetime.datetime.strptime(now_st,"%Y%m%d%H%M")
    # check_time_flag_start = check_time_flag - datetime.timedelta(minutes=30)
    check_time_flag = datetime.datetime.strptime(hour,"%Y%m%d%H")
    check_time_flag_start = check_time_flag - datetime.timedelta(hours=1)
    print ("checking path:%s %s checking time between %s and %s" % (path1,path2,str(check_time_flag_start),str(check_time_flag)))
    for path in [path1,path2,path3]:
        if os.path.exists(path):
            file_list = file_list + get_need_to_hive_file_list(path,check_time_flag_start,check_time_flag)
    if not file_list:
        print("No New files found")
        exit(0)
    # check_file_list = os.listdir(path1)
    # print (check_file_list)
    ls_cmd = 'ls -al ' + path1
    excute_ls(ls_cmd)
    print (file_list)
    md5_error_file_list = []
    load_txt_file_dict = {}
    not_gz_file_list = []
    for file_path in file_list:
        file_base_name = os.path.basename(file_path)
        cdnid = file_base_name.split('_')[2]
        file_date_str = file_base_name.split('_')[3]
        file_number = file_base_name.split('_')[4].split('.')[0]
        gz_file_name = os.path.join(os.path.dirname(file_path), "MG_CDN_%s_%s_%s.log.gz" % (cdnid, file_date_str, file_number))
        if not os.path.exists(gz_file_name):
            print("File "+gz_file_name+" not found")
            continue
        # result = is_already_load(gz_file_name)
        # if result:
        #     continue
        #记录写入数据库
        gz_file_mtime = get_file_mtime(gz_file_name).strftime('%Y-%m-%d %H:%M:%S')
        insert_sql = get_insert_sql(os.path.basename(gz_file_name),gz_file_mtime,'0')
        mysql_sql(insert_sql)
        verf_file_md5 = get_expected_md5(file_path).upper()
        gz_file_md5 = calculate_md5(gz_file_name).upper()
        if gz_file_md5 != verf_file_md5:
            print("File "+file_path+" and "+gz_file_name+" MD5 not match")
            for i in range(3):
                time.sleep(60)
                gz_file_md5 = calculate_md5(gz_file_name).upper()
                if gz_file_md5 == verf_file_md5:
                    print ("After retry, MD5:%s match" % (gz_file_md5))
                    load_txt_file_dict[file_path] = gz_file_name
                    break
            md5_error_file_list.append(file_path)


        else:
            print ("MD5:%s match" % (gz_file_md5))
            #判断是否为gz文件
            if not is_gz_file(gz_file_name):
                not_gz_file_list.append(file_path)
                continue
            load_txt_file_dict[file_path] = gz_file_name
    load_error_file_list = upload_to_hive(load_txt_file_dict)
    exit_flag = False
    if md5_error_file_list:
        print("MD5 not match file list:")
        for f in md5_error_file_list:
            print(f)
        exit_flag = True
    if load_error_file_list:
        print("Load to hive error file list:")
        for f in load_error_file_list:
            print(f)
        exit_flag = True
    if not_gz_file_list:
        print("Not a gz file list:")
        for f in not_gz_file_list:
            print(f)
        exit_flag = True
    if exit_flag:
        exit(1)
if __name__ == "__main__":
    day = sys.argv[1]
    hour = sys.argv[2]
    file_path = sys.argv[3]
    check_cdn_file(day,hour,file_path)