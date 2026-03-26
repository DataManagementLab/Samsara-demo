import cv2 as cv
import numpy as np

background = np.ones((1080+20, 3*1920+20, 3))

frame_1 = np.zeros((1080, 1920, 3))
frame_1 = cv.putText(frame_1, "Test", (40, 100), cv.FONT_HERSHEY_SIMPLEX, 2, (255, 255, 255), 4)
frame_1 = cv.putText(frame_1, "000000", (1620, 100), cv.FONT_HERSHEY_SIMPLEX, 2, (255, 255, 255), 4)


frame_2 = np.zeros((1080, 1920, 3))
frame_3 = np.zeros((1080, 1920, 3))

background[10:1090, 10:1930, :] = frame_1
#background[10:1090, 1930:1930+1920, :] = frame_2
#background[10:1090, 1930+1920:1930+1920+1920, :] = frame_3


cv.imshow('Image',background)
 
# Waits for a keystroke
cv.waitKey(0) 
 
# Destroys all the windows created
cv.destroyAllwindows()