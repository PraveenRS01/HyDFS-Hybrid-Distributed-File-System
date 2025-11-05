create /home/nk46/mp3/data/business_1.txt hydfs1.txt
create /home/nk46/mp3/data/business_2.txt hydfs2.txt
create /home/nk46/mp3/data/business_3.txt hydfs3.txt
create /home/nk46/mp3/data/business_4.txt hydfs4.txt
create /home/nk46/mp3/data/business_5.txt hydfs5.txt

ls hydfs4.txt

get hydfs4.txt /home/nk46/business_4_lcl.txt
diff business_4_lcl.txt /home/nk46/mp3/data/business_4.txt

ls hydfs4.txt
list_mem_ids

Kill 2 replicas

append /home/nk46/mp3/data/business_6.txt hydfs4.txt
append /home/nk46/mp3/data/business_7.txt hydfs4.txt

cat hydfs4_lcl.txt | grep "$(cat /home/nk46/mp3/data/business_6.txt)"
cat hydfs4_lcl.txt | grep "$(cat /home/nk46/mp3/data/business_7.txt)"

multiappend hydfs4.txt fa25-cs425-5901.cs.illinois.edu:5000,fa25-cs425-5903.cs.illinois.edu:5000,fa25-cs425-5904.cs.illinois.edu:5000,fa25-cs425-5905.cs.illinois.edu:5000 /home/nk46/mp3/data/business_8.txt,/home/nk46/mp3/data/business_9.txt,/home/nk46/mp3/data/business_10.txt,/home/nk46/mp3/data/business_11.txt

merge hydfs4.txt

getfromreplica fa25-cs425-5906.cs.illinois.edu:5000 hydfs4.txt /home/nk46/business_4_ma_1.txt
getfromreplica fa25-cs425-5905.cs.illinois.edu:5000 hydfs4.txt /home/nk46/business_4_ma_2.txt
getfromreplica fa25-cs425-5908.cs.illinois.edu:5000 hydfs4.txt /home/nk46/business_4_ma_3.txt

cat business_4_ma_1.txt | grep "$(cat /home/nk46/mp3/data/business_8.txt)"
cat business_4_ma_1.txt | grep "$(cat /home/nk46/mp3/data/business_9.txt)"
cat business_4_ma_1.txt | grep "$(cat /home/nk46/mp3/data/business_10.txt)"
cat business_4_ma_1.txt | grep "$(cat /home/nk46/mp3/data/business_11.txt)"